use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::Config;
use crate::callback::event_manager::SyncStats;
use crate::pipeline::deleter::ObjectDeleter;
use crate::pipeline::diff_lister::DiffLister;
use crate::pipeline::filter::{ExcludeRegexFilter, IncludeRegexFilter, ObjectFilter};
use crate::pipeline::key_aggregator::KeyAggregator;
use crate::pipeline::lister::ObjectLister;
use crate::pipeline::packer::ObjectVersionsPacker;
use crate::pipeline::point_in_time_resolver::ObjectPointInTimeResolver;
use crate::pipeline::stage::Stage;
use crate::pipeline::syncer::ObjectSyncer;
use crate::pipeline::terminator::Terminator;
use crate::pipeline::user_defined_filter::UserDefinedFilter;
use crate::storage::{Storage, StoragePair};
use crate::types::error::is_cancelled_error;
use crate::types::event_callback::{EventData, EventType};
use crate::types::token::PipelineCancellationToken;
use crate::types::{ObjectKeyMap, S3syncObject, SyncStatistics, SyncStatsReport};
use anyhow::{Error, anyhow};
use async_channel::{Receiver, Sender};
use tokio::task::JoinHandle;
use tracing::{debug, error};

mod deleter;
mod diff_detector;
mod diff_lister;
mod filter;
mod head_object_checker;
mod key_aggregator;
mod lister;
mod packer;
mod point_in_time_resolver;
mod stage;
mod storage_factory;
mod syncer;
mod terminator;
mod user_defined_filter;
mod versioning_info_collector;

pub struct Pipeline {
    config: Config,
    source: Storage,
    target: Storage,
    source_key_map: Option<ObjectKeyMap>,
    target_key_map: Option<ObjectKeyMap>,
    cancellation_token: PipelineCancellationToken,
    stats_receiver: Receiver<SyncStatistics>,
    has_error: Arc<AtomicBool>,
    has_warning: Arc<AtomicBool>,
    errors: Arc<Mutex<VecDeque<Error>>>,
    ready: bool,
    sync_stats_report: Arc<Mutex<SyncStatsReport>>,
    // Wrapper tasks of the pipeline stages. Each wrapper records its stage's error, so they
    // must all have finished before has_error() can be trusted.
    stage_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Pipeline {
    pub async fn new(mut config: Config, cancellation_token: PipelineCancellationToken) -> Self {
        config.disable_default_checksum_if_custom_endpoint().await;

        let has_warning = Arc::new(AtomicBool::new(false));
        let (stats_sender, stats_receiver) = async_channel::unbounded();
        let StoragePair { source, target } = storage_factory::create_storage_pair(
            config.clone(),
            cancellation_token.clone(),
            stats_sender,
            has_warning.clone(),
        )
        .await;

        let source_key_map = if is_listing_source_required(config.sync_with_delete) {
            Some(ObjectKeyMap::new(Mutex::new(HashMap::new())))
        } else {
            None
        };

        let target_key_map = if is_listing_target_required(
            config.enable_versioning,
            config.sync_with_delete,
            config.filter_config.remove_modified_filter,
            config.sync_latest_tagging,
            config.sync_latest_object_annotations,
        ) {
            Some(ObjectKeyMap::new(Mutex::new(HashMap::new())))
        } else {
            None
        };

        Self {
            config,
            source,
            target,
            source_key_map,
            target_key_map,
            cancellation_token,
            stats_receiver,
            has_error: Arc::new(AtomicBool::new(false)),
            has_warning,
            errors: Arc::new(Mutex::new(VecDeque::<Error>::new())),
            ready: true,
            sync_stats_report: Arc::new(Mutex::new(SyncStatsReport::default())),
            stage_tasks: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn spawn_stage_task<F>(&self, task: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let join_handle = tokio::spawn(task);
        self.stage_tasks.lock().unwrap().push(join_handle);
    }

    // A stage's wrapper task cancels the token and records the error only after the stage
    // has dropped its sender, so the downstream stages (and the terminator) can finish
    // before the error is recorded. Wait for every wrapper before reading has_error().
    async fn wait_for_stage_tasks(&self) {
        loop {
            let join_handles = std::mem::take(&mut *self.stage_tasks.lock().unwrap());
            if join_handles.is_empty() {
                return;
            }

            for join_handle in join_handles {
                if let Err(e) = join_handle.await {
                    self.cancellation_token.cancel();
                    log_error(
                        self.has_error.clone(),
                        self.errors.clone(),
                        e.into(),
                        "pipeline stage task failed.",
                    );
                }
            }
        }
    }

    pub async fn run(&mut self) {
        if !self.ready {
            panic!("it can be executed only once.")
        }
        self.ready = false;

        let mut event_data = EventData::new(EventType::PIPELINE_START);
        self.config
            .event_manager
            .trigger_event(event_data.clone())
            .await;

        if !self.check_prerequisites().await {
            self.shutdown().await;

            event_data.event_type = EventType::PIPELINE_END;
            self.config
                .event_manager
                .trigger_event(event_data.clone())
                .await;

            return;
        }

        if self.is_listing_target_required() {
            self.aggregate_target_keys().await;
            if self.has_error() {
                self.shutdown().await;

                event_data.event_type = EventType::PIPELINE_ERROR;
                event_data.message = Some(
                    // skipcq: RS-W1031
                    self.get_error_messages()
                        .unwrap_or_default()
                        .first()
                        .unwrap_or(&"Unknown error".to_string())
                        .to_string(),
                );
                self.config
                    .event_manager
                    .trigger_event(event_data.clone())
                    .await;

                event_data.event_type = EventType::PIPELINE_END;
                event_data.message = None;
                self.config
                    .event_manager
                    .trigger_event(event_data.clone())
                    .await;

                return;
            }
        }

        self.sync().await;

        self.shutdown().await;

        if self.has_error() {
            self.shutdown().await;

            event_data.event_type = EventType::PIPELINE_ERROR;
            event_data.message = Some(
                // skipcq: RS-W1031
                self.get_error_messages()
                    .unwrap_or_default()
                    .first()
                    .unwrap_or(&"Unknown error".to_string())
                    .to_string(),
            );
            self.config
                .event_manager
                .trigger_event(event_data.clone())
                .await;
        }

        event_data.event_type = EventType::PIPELINE_END;
        self.config
            .event_manager
            .trigger_event(event_data.clone())
            .await;
    }

    async fn shutdown(&self) {
        self.close_stats_sender();
    }

    async fn check_prerequisites(&self) -> bool {
        if self.config.enable_versioning && !self.is_both_bucket_versioning_enabled().await {
            self.print_and_store_error(None, "Versioning must be enabled on both buckets.")
                .await;

            return false;
        }

        if self.config.point_in_time.is_some() && !self.is_source_bucket_versioning_enabled().await
        {
            self.print_and_store_error(
                None,
                "--point-in-time option requires versioning enabled on the source bucket.",
            )
            .await;

            return false;
        }

        true
    }

    async fn is_both_bucket_versioning_enabled(&self) -> bool {
        let source_versioning_enabled = self.source.is_versioning_enabled().await;
        if let Err(e) = source_versioning_enabled {
            self.print_and_store_error(
                Some(e),
                "failed to check versioning status of source bucket.",
            )
            .await;

            return false;
        }

        let target_versioning_enabled = self.target.is_versioning_enabled().await;
        if let Err(e) = target_versioning_enabled {
            self.print_and_store_error(
                Some(e),
                "failed to check versioning status of target bucket.",
            )
            .await;

            return false;
        }

        source_versioning_enabled.unwrap() && target_versioning_enabled.unwrap()
    }

    async fn is_source_bucket_versioning_enabled(&self) -> bool {
        let source_versioning_enabled = self.source.is_versioning_enabled().await;
        if let Err(e) = source_versioning_enabled {
            self.print_and_store_error(
                Some(e),
                "failed to check versioning status of source bucket.",
            )
            .await;

            return false;
        }

        source_versioning_enabled.unwrap()
    }

    fn is_listing_target_required(&self) -> bool {
        is_listing_target_required(
            self.config.enable_versioning,
            self.config.sync_with_delete,
            self.config.filter_config.remove_modified_filter,
            self.config.sync_latest_tagging,
            self.config.sync_latest_object_annotations,
        )
    }

    async fn aggregate_target_keys(&self) {
        self.terminate(self.aggregate_keys_if_necessary(
            self.list_target(),
            Some(self.target_key_map.clone().unwrap()),
        ))
        .await
        .unwrap();

        self.wait_for_stage_tasks().await;
    }

    async fn sync(&mut self) {
        if self.config.enable_versioning {
            // To keep versioning order, objects must be packed after filtered
            self.terminate(
                self.sync_objects(
                    self.pack_object_versions(self.filter_objects(self.list_source())),
                ),
            )
            .await
            .unwrap();
        } else if self.config.point_in_time.is_some() {
            self.terminate(self.sync_objects(self.objects_at_point_in_time(self.list_source())))
                .await
                .unwrap();
        } else {
            self.terminate(self.sync_objects(self.filter_objects(
                self.aggregate_keys_if_necessary(
                    self.list_source(),
                    self.source_key_map.as_ref().cloned(),
                ),
            )))
            .await
            .unwrap();
        }

        self.wait_for_stage_tasks().await;

        if self.has_error() {
            return;
        }

        // Never start deletion after a cancellation (a failed stage or a user interruption):
        // the source listing may be incomplete.
        if self.cancellation_token.is_cancelled() {
            return;
        }

        if self.config.sync_with_delete {
            self.delete().await;
        }
    }

    fn list_source(&self) -> Receiver<S3syncObject> {
        let (stage, next_stage_receiver) = self.create_spsc_stage(None, self.has_warning.clone());
        let object_lister = ObjectLister::new(stage);
        let has_error = self.has_error.clone();
        let error_list = self.errors.clone();
        let cancellation_token = self.cancellation_token.clone();
        let max_keys = self.config.max_keys;

        self.spawn_stage_task(async move {
            let join_result =
                tokio::spawn(async move { object_lister.list_source(max_keys).await }).await;
            if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                cancellation_token.cancel();

                let e = if join_result.is_err() {
                    join_result.err().unwrap().into()
                } else {
                    #[allow(clippy::unnecessary_unwrap)]
                    join_result.unwrap().err().unwrap()
                };

                if is_cancelled_error(&e) {
                    return;
                }

                log_error(has_error, error_list, e, "list source objects failed.");
            }
        });

        next_stage_receiver
    }

    fn list_target(&self) -> Receiver<S3syncObject> {
        let (stage, next_stage_receiver) = self.create_spsc_stage(None, self.has_warning.clone());
        let object_lister = ObjectLister::new(stage);
        let has_error = self.has_error.clone();
        let error_list = self.errors.clone();
        let cancellation_token = self.cancellation_token.clone();
        let max_keys = self.config.max_keys;

        self.spawn_stage_task(async move {
            let join_result =
                tokio::spawn(async move { object_lister.list_target(max_keys).await }).await;
            if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                cancellation_token.cancel();

                let e = if join_result.is_err() {
                    join_result.err().unwrap().into()
                } else {
                    #[allow(clippy::unnecessary_unwrap)]
                    join_result.unwrap().err().unwrap()
                };

                if is_cancelled_error(&e) {
                    return;
                }

                log_error(has_error, error_list, e, "list target objects failed.");
            }
        });

        next_stage_receiver
    }

    fn aggregate_keys_if_necessary(
        &self,
        objects_list: Receiver<S3syncObject>,
        key_map: Option<ObjectKeyMap>,
    ) -> Receiver<S3syncObject> {
        if key_map.is_none() {
            return objects_list;
        }

        let (stage, next_stage_receiver) =
            self.create_spsc_stage(Some(objects_list), self.has_warning.clone());
        let key_aggregator = KeyAggregator::new(stage);

        let has_error = self.has_error.clone();
        let error_list = self.errors.clone();
        let cancellation_token = self.cancellation_token.clone();

        self.spawn_stage_task(async move {
            let join_result =
                tokio::spawn(async move { key_aggregator.aggregate(&key_map.unwrap()).await })
                    .await;
            if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                cancellation_token.cancel();

                let e = if join_result.is_err() {
                    join_result.err().unwrap().into()
                } else {
                    #[allow(clippy::unnecessary_unwrap)]
                    join_result.unwrap().err().unwrap()
                };

                log_error(has_error, error_list, e, "keys aggregation failed.");
            }
        });

        next_stage_receiver
    }

    fn filter_objects(&self, objects_list: Receiver<S3syncObject>) -> Receiver<S3syncObject> {
        let mut previous_stage_receiver = objects_list;

        if self.config.filter_config.before_time.is_some() {
            let (stage, new_receiver) =
                self.create_spsc_stage(Some(previous_stage_receiver), self.has_warning.clone());

            self.spawn_filter(Box::new(filter::MtimeBeforeFilter::new(stage, None)));
            debug!("MtimeBeforeFilter has been started.");

            previous_stage_receiver = new_receiver;
        }

        if self.config.filter_config.after_time.is_some() {
            let (stage, new_receiver) =
                self.create_spsc_stage(Some(previous_stage_receiver), self.has_warning.clone());

            self.spawn_filter(Box::new(filter::MtimeAfterFilter::new(stage, None)));
            debug!("MtimeAfterFilter has been started.");

            previous_stage_receiver = new_receiver;
        }

        if self.config.filter_config.smaller_size.is_some() {
            let (stage, new_receiver) =
                self.create_spsc_stage(Some(previous_stage_receiver), self.has_warning.clone());

            self.spawn_filter(Box::new(filter::SmallerSizeFilter::new(stage, None)));
            debug!("SmallerSizeFilter has been started.");

            previous_stage_receiver = new_receiver;
        }

        if self.config.filter_config.larger_size.is_some() {
            let (stage, new_receiver) =
                self.create_spsc_stage(Some(previous_stage_receiver), self.has_warning.clone());

            self.spawn_filter(Box::new(filter::LargerSizeFilter::new(stage, None)));
            debug!("LargerSizeFilter has been started.");

            previous_stage_receiver = new_receiver;
        }

        if self.config.filter_config.include_regex.is_some() {
            let (stage, new_receiver) =
                self.create_spsc_stage(Some(previous_stage_receiver), self.has_warning.clone());

            self.spawn_filter(Box::new(IncludeRegexFilter::new(stage, None)));
            debug!("IncludeRegexFilter has been started.");

            previous_stage_receiver = new_receiver;
        }

        if self.config.filter_config.exclude_regex.is_some() {
            let (stage, new_receiver) =
                self.create_spsc_stage(Some(previous_stage_receiver), self.has_warning.clone());

            self.spawn_filter(Box::new(ExcludeRegexFilter::new(stage, None)));
            debug!("ExcludeRegexFilter has been started.");

            previous_stage_receiver = new_receiver;
        }

        if self
            .config
            .filter_config
            .filter_manager
            .is_callback_registered()
        {
            let (stage, new_receiver) =
                self.create_spsc_stage(Some(previous_stage_receiver), self.has_warning.clone());

            // Lua filter callback is implemented as a user-defined filter
            self.spawn_user_defined_filter(stage);
            debug!("UserDefinedFilter has been started.");

            previous_stage_receiver = new_receiver;
        }

        if !self.config.enable_versioning && !self.config.filter_config.remove_modified_filter {
            let (stage, new_receiver) =
                self.create_spsc_stage(Some(previous_stage_receiver), self.has_warning.clone());
            self.spawn_filter(Box::new(filter::TargetModifiedFilter::new(
                stage,
                self.target_key_map.clone(),
            )));
            debug!("TargetModifiedFilter has started.");

            previous_stage_receiver = new_receiver;
        }

        previous_stage_receiver
    }

    fn spawn_filter(&self, filter: Box<dyn ObjectFilter + Send + Sync>) {
        let has_error = self.has_error.clone();
        let error_list = self.errors.clone();
        let cancellation_token = self.cancellation_token.clone();

        self.spawn_stage_task(async move {
            let join_result = tokio::spawn(async move { filter.filter().await }).await;

            if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                cancellation_token.cancel();

                let e = if join_result.is_err() {
                    join_result.err().unwrap().into()
                } else {
                    #[allow(clippy::unnecessary_unwrap)]
                    join_result.unwrap().err().unwrap()
                };

                log_error(has_error, error_list, e, "filter objects failed.");
            }
        });
    }

    fn spawn_user_defined_filter(&self, stage: Stage) {
        let has_error = self.has_error.clone();
        let error_list = self.errors.clone();
        let cancellation_token = self.cancellation_token.clone();

        let mut user_defined_filter = UserDefinedFilter::new(stage);

        self.spawn_stage_task(async move {
            let join_result = tokio::spawn(async move { user_defined_filter.filter().await }).await;
            if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                cancellation_token.cancel();

                let e = if join_result.is_err() {
                    join_result.err().unwrap().into()
                } else {
                    #[allow(clippy::unnecessary_unwrap)]
                    join_result.unwrap().err().unwrap()
                };

                log_error(
                    has_error,
                    error_list,
                    e,
                    "filter objects(user defined) failed.",
                );
            }
        });
    }

    fn sync_objects(&self, target_objects: Receiver<S3syncObject>) -> Receiver<S3syncObject> {
        let (sender, next_stage_receiver) =
            async_channel::bounded::<S3syncObject>(self.config.object_listing_queue_size as usize);

        for worker_index in 0..(self.config.worker_size) {
            let stage = self.create_mpmc_stage(
                sender.clone(),
                target_objects.clone(),
                self.has_warning.clone(),
            );

            let object_syncer = ObjectSyncer::new(
                stage,
                worker_index,
                self.get_sync_stats_report(),
                self.target_key_map.clone(),
            );
            let has_error = self.has_error.clone();
            let error_list = self.errors.clone();
            let cancellation_token = self.cancellation_token.clone();

            self.spawn_stage_task(async move {
                let join_result = tokio::spawn(async move { object_syncer.sync().await }).await;
                if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                    cancellation_token.cancel();

                    let e = if join_result.is_err() {
                        join_result.err().unwrap().into()
                    } else {
                        #[allow(clippy::unnecessary_unwrap)]
                        join_result.unwrap().err().unwrap()
                    };

                    log_error(has_error, error_list, e, "sync objects failed.");
                }
            });
        }

        next_stage_receiver
    }

    fn pack_object_versions(
        &self,
        target_objects: Receiver<S3syncObject>,
    ) -> Receiver<S3syncObject> {
        let (stage, new_receiver) =
            self.create_spsc_stage(Some(target_objects), self.has_warning.clone());
        let packer = ObjectVersionsPacker::new(stage);
        let has_error = self.has_error.clone();
        let error_list = self.errors.clone();
        let cancellation_token = self.cancellation_token.clone();
        self.spawn_stage_task(async move {
            let join_result = tokio::spawn(async move { packer.pack().await }).await;
            if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                cancellation_token.cancel();

                let e = if join_result.is_err() {
                    join_result.err().unwrap().into()
                } else {
                    #[allow(clippy::unnecessary_unwrap)]
                    join_result.unwrap().err().unwrap()
                };

                log_error(has_error, error_list, e, "pack objects failed.");
            }
        });

        new_receiver
    }

    fn objects_at_point_in_time(
        &self,
        source_objects: Receiver<S3syncObject>,
    ) -> Receiver<S3syncObject> {
        // Resolve the version at the point in time first, then filter that single resolved
        // version. Filtering individual versions before resolving would let an older
        // version (or a filtered-out delete marker's predecessor) take the place of the
        // object that actually existed at the point in time.
        self.pack_object_versions(
            self.filter_objects(self.resolve_objects_at_point_in_time(source_objects)),
        )
    }

    fn resolve_objects_at_point_in_time(
        &self,
        target_objects: Receiver<S3syncObject>,
    ) -> Receiver<S3syncObject> {
        let (stage, new_receiver) =
            self.create_spsc_stage(Some(target_objects), self.has_warning.clone());
        let resolver = ObjectPointInTimeResolver::new(stage);
        let has_error = self.has_error.clone();
        let error_list = self.errors.clone();
        let cancellation_token = self.cancellation_token.clone();
        self.spawn_stage_task(async move {
            let join_result = tokio::spawn(async move { resolver.resolve().await }).await;
            if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                cancellation_token.cancel();

                let e = if join_result.is_err() {
                    join_result.err().unwrap().into()
                } else {
                    #[allow(clippy::unnecessary_unwrap)]
                    join_result.unwrap().err().unwrap()
                };

                log_error(
                    has_error,
                    error_list,
                    e,
                    "object point-in-time resolver failed.",
                );
            }
        });

        new_receiver
    }

    fn terminate(&self, synced_objects: Receiver<S3syncObject>) -> JoinHandle<()> {
        let terminator = Terminator::new(synced_objects);

        tokio::spawn(async move {
            terminator.terminate().await;
        })
    }

    async fn delete(&mut self) {
        self.terminate(self.delete_target_objects(self.list_diff()))
            .await
            .unwrap();

        self.wait_for_stage_tasks().await;
    }

    fn list_diff(&self) -> Receiver<S3syncObject> {
        let (stage, next_stage_receiver) = self.create_spsc_stage(None, self.has_warning.clone());
        let diff_lister = DiffLister::new(stage);
        let has_error = self.has_error.clone();
        let error_list = self.errors.clone();
        let cancellation_token = self.cancellation_token.clone();

        let source_key_map = self.source_key_map.clone().unwrap();
        let target_key_map = self.target_key_map.clone().unwrap();
        // The source listing has completed.
        let unlisted_keys = self.source.unlisted_keys();
        self.spawn_stage_task(async move {
            let join_result = tokio::spawn(async move {
                diff_lister
                    .list(&source_key_map, &target_key_map, &unlisted_keys)
                    .await
            })
            .await;
            if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                cancellation_token.cancel();

                let e = if join_result.is_err() {
                    join_result.err().unwrap().into()
                } else {
                    #[allow(clippy::unnecessary_unwrap)]
                    join_result.unwrap().err().unwrap()
                };

                log_error(has_error, error_list, e, "difference detection failed.");
            }
        });

        next_stage_receiver
    }

    fn delete_target_objects(
        &self,
        target_objects: Receiver<S3syncObject>,
    ) -> Receiver<S3syncObject> {
        let (sender, next_stage_receiver) =
            async_channel::bounded::<S3syncObject>(self.config.object_listing_queue_size as usize);

        let delete_counter = Arc::new(AtomicU64::new(0));
        for worker_index in 0..(self.config.worker_size) {
            let stage = self.create_mpmc_stage(
                sender.clone(),
                target_objects.clone(),
                self.has_warning.clone(),
            );
            let object_deleter = ObjectDeleter::new(
                stage,
                worker_index,
                self.target_key_map.clone(),
                delete_counter.clone(),
            );
            let has_error = self.has_error.clone();
            let error_list = self.errors.clone();
            let cancellation_token = self.cancellation_token.clone();

            self.spawn_stage_task(async move {
                let join_result =
                    tokio::spawn(async move { object_deleter.delete_target().await }).await;
                if join_result.is_err() || join_result.as_ref().unwrap().is_err() {
                    cancellation_token.cancel();

                    let e = if join_result.is_err() {
                        join_result.err().unwrap().into()
                    } else {
                        #[allow(clippy::unnecessary_unwrap)]
                        join_result.unwrap().err().unwrap()
                    };

                    log_error(has_error, error_list, e, "delete target objects failed.");
                }
            });
        }

        next_stage_receiver
    }

    fn create_spsc_stage(
        &self,
        previous_stage_receiver: Option<Receiver<S3syncObject>>,
        has_warning: Arc<AtomicBool>,
    ) -> (Stage, Receiver<S3syncObject>) {
        let (sender, next_stage_receiver) =
            async_channel::bounded::<S3syncObject>(self.config.object_listing_queue_size as usize);
        let stage = Stage::new(
            self.config.clone(),
            Some(dyn_clone::clone_box(&*self.source)),
            Some(dyn_clone::clone_box(&*self.target)),
            previous_stage_receiver,
            Some(sender),
            self.cancellation_token.clone(),
            has_warning,
        );

        (stage, next_stage_receiver)
    }

    fn create_mpmc_stage(
        &self,
        sender: Sender<S3syncObject>,
        receiver: Receiver<S3syncObject>,
        has_warning: Arc<AtomicBool>,
    ) -> Stage {
        Stage::new(
            self.config.clone(),
            Some(dyn_clone::clone_box(&*self.source)),
            Some(dyn_clone::clone_box(&*self.target)),
            Some(receiver),
            Some(sender),
            self.cancellation_token.clone(),
            has_warning,
        )
    }

    async fn print_and_store_error(&self, e: Option<Error>, message: &str) {
        self.has_error.store(true, Ordering::SeqCst);

        let mut event_data = EventData::new(EventType::PIPELINE_ERROR);
        if let Some(e) = e {
            let error = e.to_string();
            let source = e.source();

            event_data.message = Some(format!("{error}: {message}"));
            self.config
                .event_manager
                .trigger_event(event_data.clone())
                .await;

            error!(error = error, source = source, message);
            self.errors.lock().unwrap().push_back(e);
        } else {
            event_data.message = Some(message.to_string());
            self.config
                .event_manager
                .trigger_event(event_data.clone())
                .await;

            error!("{}", message.to_string());
            self.errors
                .lock()
                .unwrap()
                .push_back(anyhow!(message.to_string()));
        }
    }

    pub fn get_stats_receiver(&self) -> Receiver<SyncStatistics> {
        self.stats_receiver.clone()
    }

    pub fn has_error(&self) -> bool {
        self.has_error.load(Ordering::SeqCst)
    }

    pub fn has_warning(&self) -> bool {
        self.has_warning.load(Ordering::SeqCst)
    }

    pub fn get_errors_and_consume(&self) -> Option<Vec<Error>> {
        if !self.has_error() {
            return None;
        }

        let error_list = self.errors.clone();
        let mut error_list = error_list.lock().unwrap();

        let mut errors_to_return = Vec::<Error>::new();
        for _ in 0..error_list.len() {
            errors_to_return.push(error_list.pop_front().unwrap());
        }

        Some(errors_to_return)
    }

    pub fn get_error_messages(&self) -> Option<Vec<String>> {
        if !self.has_error() {
            return None;
        }

        let error_list = self.errors.clone();
        let error_list = error_list.lock().unwrap();
        let mut errors_to_return = Vec::<String>::new();
        for error in error_list.iter() {
            errors_to_return.push(error.to_string());
        }

        Some(errors_to_return)
    }

    pub fn get_sync_stats_report(&self) -> Arc<Mutex<SyncStatsReport>> {
        self.sync_stats_report.clone()
    }

    pub async fn get_sync_stats(&self) -> SyncStats {
        self.config.event_manager.sync_stats.lock().await.clone()
    }

    pub fn close_stats_sender(&self) {
        self.source.get_stats_sender().close();
        self.target.get_stats_sender().close();
    }
}

fn log_error(
    has_error: Arc<AtomicBool>,
    errors: Arc<Mutex<VecDeque<Error>>>,
    e: Error,
    message: &str,
) {
    has_error.store(true, Ordering::SeqCst);

    let error = e.to_string();
    let source = e.source();

    error!(error = error, source = source, message);

    let mut error_list = errors.lock().unwrap();
    error_list.push_back(e);
}

fn is_listing_source_required(delete_target: bool) -> bool {
    delete_target
}

fn is_listing_target_required(
    enable_versioning: bool,
    delete_target: bool,
    remove_modified_filter: bool,
    sync_latest_tagging: bool,
    sync_latest_object_annotations: bool,
) -> bool {
    if enable_versioning || sync_latest_tagging || sync_latest_object_annotations {
        return false;
    }

    delete_target || !remove_modified_filter
}

#[cfg(test)]
mod tests {
    use crate::config::args::parse_from_args;
    use crate::types::token::create_pipeline_cancellation_token;
    use std::path::PathBuf;
    use tracing_subscriber::EnvFilter;

    use super::*;

    const WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START: u64 = 500;
    const TEST_SOURCE_OBJECTS_COUNT: usize = 6;
    const TEST_SYNC_OBJECTS_COUNT: usize = 1;

    #[tokio::test]
    async fn new_pipeline() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "s3://source-bucket",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        let sync_stats = pipeline.get_sync_stats().await;
        assert_eq!(sync_stats.stats_transferred_object, 0);
    }

    #[tokio::test]
    async fn run_pipeline() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--head-each-target",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        assert!(!pipeline.get_stats_receiver().is_empty());
        assert!(!pipeline.has_error());
    }

    #[tokio::test]
    async fn run_pipeline_check_size() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--head-each-target",
            "--check-size",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        assert!(!pipeline.get_stats_receiver().is_empty());
        assert!(!pipeline.has_error());
    }

    #[tokio::test]
    #[should_panic]
    async fn run_pipeline_twice() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--head-each-target",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        pipeline.run().await;
    }

    #[tokio::test]
    async fn run_pipeline_with_skip() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--remove-modified-filter",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        assert!(!pipeline.get_stats_receiver().is_empty());
        assert!(!pipeline.has_error());
    }

    #[tokio::test]
    async fn run_pipeline_with_dry_run() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--remove-modified-filter",
            "--dry-run",
            "./test_data/source/dir1/",
            "./test_data/target/put_dry_run_test/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        assert!(!pipeline.get_stats_receiver().is_empty());
        assert!(!pipeline.has_error());

        assert!(
            !PathBuf::from("./test_data/target/put_dry_run_test/6byte.dat")
                .try_exists()
                .unwrap()
        );
    }

    #[tokio::test]
    async fn run_pipeline_with_delete() {
        init_dummy_tracing_subscriber();

        {
            tokio::fs::File::create("./test_data/target/delete_test/data1")
                .await
                .unwrap();
        }

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--delete",
            "./test_data/source/dir2/",
            "./test_data/target/delete_test/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        assert!(!pipeline.get_stats_receiver().is_empty());
        assert!(!pipeline.has_error());

        assert!(
            !PathBuf::from("./test_data/target/delete_test/data1")
                .try_exists()
                .unwrap()
        );
    }

    #[tokio::test]
    async fn run_pipeline_with_delete_cancel() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--delete",
            "./test_data/source/dir2/",
            "./test_data/target/delete_test/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let cancellation_token = create_pipeline_cancellation_token();
        let mut pipeline = Pipeline::new(config, cancellation_token.clone()).await;
        cancellation_token.cancel();

        pipeline.run().await;

        assert!(!pipeline.has_error());
    }

    #[tokio::test]
    async fn wait_for_stage_tasks_waits_for_late_error_recording() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;

        // Simulates a stage wrapper that records its error only after its stage has finished.
        let has_error = pipeline.has_error.clone();
        let error_list = pipeline.errors.clone();
        pipeline.spawn_stage_task(async move {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            log_error(has_error, error_list, anyhow!("listing failed"), "test.");
        });

        assert!(!pipeline.has_error());
        pipeline.wait_for_stage_tasks().await;
        assert!(pipeline.has_error());
        assert!(pipeline.stage_tasks.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn wait_for_stage_tasks_records_panicked_stage_task() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source/dir1/",
            "./test_data/target/dir1/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();
        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;

        pipeline.spawn_stage_task(async move {
            panic!("stage wrapper panicked");
        });

        pipeline.wait_for_stage_tasks().await;
        assert!(pipeline.has_error());
        assert!(pipeline.cancellation_token.is_cancelled());
    }

    #[tokio::test]
    async fn run_pipeline_with_delete_cancelled_does_not_delete() {
        init_dummy_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        let extra_file = target_dir.path().join("extra_data");
        tokio::fs::File::create(&extra_file).await.unwrap();
        let target = format!("{}/", target_dir.path().to_str().unwrap());

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--delete",
            "./test_data/source/dir2/",
            target.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let cancellation_token = create_pipeline_cancellation_token();
        let mut pipeline = Pipeline::new(config, cancellation_token.clone()).await;
        cancellation_token.cancel();

        pipeline.run().await;

        // A cancelled pipeline (e.g. a failed source listing) must never reach the
        // deletion stage, since the source key map may be incomplete.
        assert!(extra_file.try_exists().unwrap());
    }

    #[tokio::test]
    async fn run_pipeline_with_delete_check_size() {
        init_dummy_tracing_subscriber();

        {
            tokio::fs::File::create("./test_data/target/delete_test2/data1")
                .await
                .unwrap();
        }

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--check-size",
            "--delete",
            "./test_data/source/dir2/",
            "./test_data/target/delete_test2/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        assert!(!pipeline.get_stats_receiver().is_empty());
        assert!(!pipeline.has_error());

        assert!(
            !PathBuf::from("./test_data/target/delete_test2/data1")
                .try_exists()
                .unwrap()
        );
    }

    #[tokio::test]
    async fn run_pipeline_with_dry_run_delete() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--dry-run",
            "--delete",
            "./test_data/source/dir2/",
            "./test_data/target/delete_dry_run_test/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        assert!(!pipeline.get_stats_receiver().is_empty());
        assert!(!pipeline.has_error());

        assert!(
            PathBuf::from("./test_data/target/delete_dry_run_test/data1")
                .try_exists()
                .unwrap()
        )
    }

    #[tokio::test]
    async fn run_pipeline_sync_error() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--source-profile",
            "source_profile",
            "--target-profile",
            "target_profile",
            "--aws-max-attempts",
            "1",
            "--source-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "s3://invalid_bucket",
            "s3://invalid_bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        assert!(pipeline.has_error());
    }

    #[tokio::test]
    async fn list_source() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "./test_data/source",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        let receiver = pipeline.list_source();

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;

        assert_eq!(receiver.len(), TEST_SOURCE_OBJECTS_COUNT);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_source_error() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let args = vec![
            "s3sync",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--warn-as-error",
            "./test_data/denied_dir2",
            "s3://target-bucket",
        ];
        let mut permissions = fs::metadata("./test_data/denied_dir2")
            .unwrap()
            .permissions();
        permissions.set_mode(0o000);
        fs::set_permissions("./test_data/denied_dir2", permissions).unwrap();

        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        let receiver = pipeline.list_source();

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;

        permissions = fs::metadata("./test_data/denied_dir2")
            .unwrap()
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions("./test_data/denied_dir2", permissions).unwrap();

        assert_eq!(receiver.len(), 0);
        assert!(pipeline.has_error());
    }

    #[tokio::test]
    async fn list_target() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source",
            "./test_data/source",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        let receiver = pipeline.list_target();

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;

        assert_eq!(receiver.len(), TEST_SOURCE_OBJECTS_COUNT);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn list_target_error() {
        init_dummy_tracing_subscriber();

        use std::fs;
        use std::os::unix::fs::PermissionsExt;

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--warn-as-error",
            "./test_data/source",
            "./test_data/denied_dir3",
        ];
        let mut permissions = fs::metadata("./test_data/denied_dir3")
            .unwrap()
            .permissions();
        permissions.set_mode(0o000);
        fs::set_permissions("./test_data/denied_dir3", permissions).unwrap();

        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        let receiver = pipeline.list_target();

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;

        permissions = fs::metadata("./test_data/denied_dir3")
            .unwrap()
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions("./test_data/denied_dir3", permissions).unwrap();

        assert_eq!(receiver.len(), 0);
        assert!(pipeline.has_error());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn get_errors_and_consume_some() {
        init_dummy_tracing_subscriber();

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let args = vec![
            "s3sync",
            "--source-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--target-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--aws-max-attempts",
            "1",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "s3://source-bucket",
            "s3://target-bucket",
        ];

        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.list_target();
        tokio::time::sleep(std::time::Duration::from_millis(5000)).await;

        assert!(pipeline.has_error());
        assert_eq!(pipeline.get_errors_and_consume().unwrap().len(), 1);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn get_error_messages_some() {
        init_dummy_tracing_subscriber();

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let args = vec![
            "s3sync",
            "--source-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--target-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--aws-max-attempts",
            "1",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "s3://source-bucket",
            "s3://target-bucket",
        ];

        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.list_target();
        tokio::time::sleep(std::time::Duration::from_millis(5000)).await;

        assert!(pipeline.has_error());
        assert_eq!(pipeline.get_error_messages().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn get_errors_and_consume_none() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source",
            "./test_data/source",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.list_target();

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;

        assert!(!pipeline.has_error());
        assert!(pipeline.get_errors_and_consume().is_none());
    }

    #[tokio::test]
    async fn get_error_messages_none() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "./test_data/source",
            "./test_data/source",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.list_target();

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;

        assert!(!pipeline.has_error());
        assert!(pipeline.get_error_messages().is_none());
    }

    #[tokio::test]
    async fn with_filters() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--filter-mtime-before",
            "2060-01-01T00:00:00.000Z",
            "--filter-mtime-after",
            "1971-01-01T00:00:00.000Z",
            "--filter-include-regex",
            r".+\.(csv|pdf)$",
            "--filter-exclude-regex",
            r".+\.(xlsx|docx)$",
            "--filter-smaller-size",
            "5MiB",
            "--filter-larger-size",
            "100000",
            "./test_data/source",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.filter_objects(pipeline.list_source());
    }

    #[tokio::test]
    async fn with_filters_all_through() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--remove-modified-filter",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--filter-mtime-before",
            "2060-01-01T00:00:00.000Z",
            "--filter-mtime-after",
            "1971-01-01T00:00:00.000Z",
            "--filter-smaller-size",
            "5MiB",
            "--filter-larger-size",
            "2",
            "--filter-include-regex",
            r".+\.(data|pdf)$",
            "--filter-exclude-regex",
            r".+\.(xlsx|docx)$",
            "./test_data/source",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.filter_objects(pipeline.list_source());

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;
    }

    #[tokio::test]
    async fn with_filters_cancel() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--remove-modified-filter",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--filter-mtime-before",
            "2060-01-01T00:00:00.000Z",
            "--filter-mtime-after",
            "1971-01-01T00:00:00.000Z",
            "--filter-smaller-size",
            "5MiB",
            "--filter-larger-size",
            "2",
            "--filter-include-regex",
            r".+\.(data|pdf)$",
            "--filter-exclude-regex",
            r".+\.(xlsx|docx)$",
            "./test_data/source",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let cancellation_token = create_pipeline_cancellation_token();

        let pipeline = Pipeline::new(config, cancellation_token.clone()).await;
        cancellation_token.cancel();

        pipeline.filter_objects(pipeline.list_source());

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;
    }

    #[tokio::test]
    async fn no_filters() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "./test_data/source",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        let receiver = pipeline.filter_objects(pipeline.list_source());

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;

        assert_eq!(receiver.len(), TEST_SOURCE_OBJECTS_COUNT);
    }

    fn object_version(key: &str, version_id: &str, size: i64, secs: i64) -> S3syncObject {
        S3syncObject::Versioning(
            aws_sdk_s3::types::ObjectVersion::builder()
                .key(key)
                .version_id(version_id)
                .size(size)
                .last_modified(aws_smithy_types::DateTime::from_secs(secs))
                .is_latest(false)
                .build(),
        )
    }

    fn delete_marker(key: &str, version_id: &str, secs: i64) -> S3syncObject {
        S3syncObject::DeleteMarker(
            aws_sdk_s3::types::DeleteMarkerEntry::builder()
                .key(key)
                .version_id(version_id)
                .last_modified(aws_smithy_types::DateTime::from_secs(secs))
                .is_latest(true)
                .build(),
        )
    }

    // Runs the point-in-time stages over the given source versions and returns the
    // (key, version_id) of every resolved object that reaches the syncer.
    async fn run_point_in_time_stages(
        filter_args: Vec<&str>,
        source_objects: Vec<S3syncObject>,
    ) -> Vec<(String, String)> {
        let mut args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--point-in-time",
            "2025-01-01T00:00:00Z",
        ];
        args.extend(filter_args);
        args.extend(["s3://source-bucket", "s3://target-bucket"]);
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;

        let (sender, receiver) = async_channel::bounded::<S3syncObject>(1000);
        for object in source_objects {
            sender.send(object).await.unwrap();
        }
        sender.close();

        let output = pipeline.objects_at_point_in_time(receiver);
        let mut resolved = vec![];
        while let Ok(object) = output.recv().await {
            for version in crate::types::unpack_object_versions(&object) {
                resolved.push((
                    version.key().to_string(),
                    version.version_id().unwrap().to_string(),
                ));
            }
        }
        // The stage wrappers record their errors after the output is closed.
        pipeline.wait_for_stage_tasks().await;
        assert!(!pipeline.has_error());

        resolved
    }

    // 2024-01-01T00:00:00Z and 2024-06-01T00:00:00Z
    const SECS_2024_01_01: i64 = 1_704_067_200;
    const SECS_2024_06_01: i64 = 1_717_200_000;

    #[tokio::test]
    async fn point_in_time_filters_apply_to_resolved_version() {
        init_dummy_tracing_subscriber();

        // The version current at the point in time is "a-v2" (10 bytes). It is filtered out
        // by size, so the key must be skipped instead of falling back to the older "a-v1".
        let resolved = run_point_in_time_stages(
            vec!["--filter-larger-size", "100"],
            vec![
                object_version("a", "a-v1", 1000, SECS_2024_01_01),
                object_version("a", "a-v2", 10, SECS_2024_06_01),
                object_version("b", "b-v1", 10, SECS_2024_01_01),
                object_version("b", "b-v2", 1000, SECS_2024_06_01),
            ],
        )
        .await;

        assert_eq!(resolved, vec![("b".to_string(), "b-v2".to_string())]);
    }

    #[tokio::test]
    async fn point_in_time_filtered_delete_marker_does_not_resurrect_object() {
        init_dummy_tracing_subscriber();

        // "a" is deleted at the point in time. The delete marker is outside the mtime filter
        // window, but that must not make the older version "a-v1" visible again.
        let resolved = run_point_in_time_stages(
            vec!["--filter-mtime-before", "2024-03-01T00:00:00Z"],
            vec![
                object_version("a", "a-v1", 1000, SECS_2024_01_01),
                delete_marker("a", "a-dm", SECS_2024_06_01),
                object_version("b", "b-v1", 1000, SECS_2024_01_01),
            ],
        )
        .await;

        assert_eq!(resolved, vec![("b".to_string(), "b-v1".to_string())]);
    }

    #[tokio::test]
    async fn point_in_time_without_filters_resolves_latest_version() {
        init_dummy_tracing_subscriber();

        let resolved = run_point_in_time_stages(
            vec![],
            vec![
                object_version("a", "a-v1", 1000, SECS_2024_01_01),
                object_version("a", "a-v2", 10, SECS_2024_06_01),
                object_version("b", "b-v1", 1000, SECS_2024_01_01),
                delete_marker("b", "b-dm", SECS_2024_06_01),
            ],
        )
        .await;

        assert_eq!(resolved, vec![("a".to_string(), "a-v2".to_string())]);
    }

    #[tokio::test]
    async fn sync_object() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--allow-both-local-storage",
            "--remove-modified-filter",
            "./test_data/source/dir1/",
            "./test_data/target/sync_test/",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        let receiver = pipeline.sync_objects(pipeline.list_source());

        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_TASK_START,
        ))
        .await;

        assert_eq!(receiver.len(), TEST_SYNC_OBJECTS_COUNT);
    }

    #[tokio::test]
    async fn terminate() {
        init_dummy_tracing_subscriber();

        let args = vec![
            "s3sync",
            "--target-access-key",
            "target_access_key",
            "--target-secret-access-key",
            "target_secret_access_key",
            "--filter-mtime-before",
            "2060-01-01T00:00:00.000Z",
            "--filter-mtime-after",
            "1971-01-01T00:00:00.000Z",
            "./test_data/source",
            "s3://target-bucket",
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        let join_handle = pipeline.terminate(pipeline.list_source());

        join_handle.await.unwrap();
    }

    #[test]
    fn is_listing_target_required_test() {
        init_dummy_tracing_subscriber();

        assert!(is_listing_target_required(false, true, false, false, false));
        assert!(!is_listing_target_required(
            false, false, true, false, false
        ));
        assert!(!is_listing_target_required(
            false, false, false, false, true
        ));
        assert!(is_listing_target_required(
            false, false, false, false, false
        ));
        assert!(is_listing_target_required(false, true, true, false, false));

        assert!(!is_listing_target_required(true, true, false, false, false));
        assert!(!is_listing_target_required(true, false, true, false, false));
        assert!(!is_listing_target_required(
            true, false, false, false, false
        ));
        assert!(!is_listing_target_required(true, true, true, false, false));

        assert!(!is_listing_target_required(false, true, false, true, false));
        assert!(!is_listing_target_required(false, false, true, true, false));
        assert!(!is_listing_target_required(
            false, false, false, true, false
        ));
        assert!(!is_listing_target_required(true, true, true, true, false));
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn is_source_bucket_versioning_enabled_error() {
        init_dummy_tracing_subscriber();

        assert!(
            !nix::unistd::geteuid().is_root(),
            "tests must not run as root"
        );

        let args = vec![
            "s3sync",
            "--source-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--target-endpoint-url",
            "https://invalid-s3-endpoint-url.6329313.local:65535",
            "--aws-max-attempts",
            "1",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "s3://source-bucket",
            "s3://target-bucket",
        ];

        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        // GetBucketVersioning fails against the invalid endpoint, so the error is stored
        // and the method returns false.
        assert!(!pipeline.is_source_bucket_versioning_enabled().await);
        assert!(pipeline.has_error());
    }

    // Runs a sync with --delete from `source` on a fake S3, which lists `listed_keys`, to the
    // local directory `target_dir`, and returns the number of requests other than listings.
    async fn run_delete_from_fake_s3_prefix(
        source: &str,
        listed_keys: &'static [&'static str],
        target_dir: &std::path::Path,
    ) -> usize {
        use crate::storage::s3::fake_s3::{FakeResponse, FakeS3};

        let fake_s3 = FakeS3::start_with(move |request| {
            if request.method == "GET" && request.target.contains("list-type=2") {
                let contents: String = listed_keys
                    .iter()
                    .map(|key| {
                        format!(
                            "<Contents><Key>{key}</Key>\
                             <LastModified>2020-01-01T00:00:00.000Z</LastModified>\
                             <ETag>&quot;0123456789abcdef0123456789abcdef&quot;</ETag>\
                             <Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>"
                        )
                    })
                    .collect();
                return FakeResponse::xml(
                    200,
                    &format!(
                        "<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
                    ),
                );
            }
            FakeResponse::xml(500, "<Error><Code>InternalError</Code></Error>")
        })
        .await;

        let target_path = format!("{}/", target_dir.to_str().unwrap());
        let args = vec![
            "s3sync",
            "--source-access-key",
            "source_access_key",
            "--source-secret-access-key",
            "source_secret_access_key",
            "--source-region",
            "us-east-1",
            "--source-endpoint-url",
            fake_s3.endpoint_url.as_str(),
            "--source-force-path-style",
            "--aws-max-attempts",
            "1",
            "--force-retry-count",
            "1",
            "--force-retry-interval-milliseconds",
            "1",
            "--delete",
            source,
            target_path.as_str(),
        ];
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;
        assert!(!pipeline.has_error());

        fake_s3
            .requests()
            .iter()
            .filter(|request| !request.target.contains("list-type=2"))
            .count()
    }

    #[tokio::test]
    async fn delete_keeps_local_files_of_an_s3_prefix_without_trailing_slash() {
        init_dummy_tracing_subscriber();

        // Synced before from s3://source-bucket/dir, where the keys are "/a" and "/sub/b".
        let target_dir = tempfile::tempdir().unwrap();
        std::fs::write(target_dir.path().join("a"), "a").unwrap();
        std::fs::create_dir(target_dir.path().join("sub")).unwrap();
        std::fs::write(target_dir.path().join("sub").join("b"), "b").unwrap();

        let other_requests = run_delete_from_fake_s3_prefix(
            "s3://source-bucket/dir",
            &["dir/a", "dir/sub/b"],
            target_dir.path(),
        )
        .await;

        assert!(target_dir.path().join("a").exists());
        assert!(target_dir.path().join("sub").join("b").exists());
        // The local files are newer than the source objects, so nothing is downloaded again.
        assert_eq!(other_requests, 0);
    }

    #[tokio::test]
    async fn delete_keeps_local_files_of_s3_keys_with_repeated_slashes() {
        init_dummy_tracing_subscriber();

        // The key "sub//b" is stored in the local file "sub/b".
        let target_dir = tempfile::tempdir().unwrap();
        std::fs::write(target_dir.path().join("a"), "a").unwrap();
        std::fs::create_dir(target_dir.path().join("sub")).unwrap();
        std::fs::write(target_dir.path().join("sub").join("b"), "b").unwrap();

        let other_requests = run_delete_from_fake_s3_prefix(
            "s3://source-bucket/dir/",
            &["dir/a", "dir/sub//b"],
            target_dir.path(),
        )
        .await;

        assert!(target_dir.path().join("a").exists());
        assert!(target_dir.path().join("sub").join("b").exists());
        assert_eq!(other_requests, 0);
    }

    #[tokio::test]
    async fn delete_removes_local_files_missing_in_an_s3_prefix_without_trailing_slash() {
        init_dummy_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        std::fs::write(target_dir.path().join("a"), "a").unwrap();
        std::fs::write(target_dir.path().join("removed"), "removed").unwrap();

        run_delete_from_fake_s3_prefix("s3://source-bucket/dir", &["dir/a"], target_dir.path())
            .await;

        assert!(target_dir.path().join("a").exists());
        assert!(!target_dir.path().join("removed").exists());
    }

    #[tokio::test]
    async fn delete_does_not_panic_when_two_s3_keys_share_a_local_file() {
        init_dummy_tracing_subscriber();

        // With the prefix "dir", the keys are "a" and "/a": both are stored in the local file "a".
        let target_dir = tempfile::tempdir().unwrap();
        std::fs::write(target_dir.path().join("a"), "a").unwrap();

        run_delete_from_fake_s3_prefix(
            "s3://source-bucket/dir",
            &["dir/a", "dira"],
            target_dir.path(),
        )
        .await;

        assert!(target_dir.path().join("a").exists());
    }

    /// Syncs a local source holding `file.dat` and a dangling symlink `cache` to a local target
    /// holding `cache/keep.dat`, `cache/tmp.dat` and `stale.dat`, with --delete. Returns the
    /// pipeline's error messages.
    #[cfg(target_family = "unix")]
    async fn run_delete_with_dangling_symlink(
        extra_args: &[&str],
        target_dir: &std::path::Path,
    ) -> Option<Vec<String>> {
        let source_dir = tempfile::tempdir().unwrap();
        std::fs::write(source_dir.path().join("file.dat"), "data").unwrap();
        // The symlink's target may be a disk that is not mounted.
        std::os::unix::fs::symlink("missing", source_dir.path().join("cache")).unwrap();

        std::fs::create_dir(target_dir.join("cache")).unwrap();
        std::fs::write(target_dir.join("cache").join("keep.dat"), "keep").unwrap();
        std::fs::write(target_dir.join("cache").join("tmp.dat"), "tmp").unwrap();
        std::fs::write(target_dir.join("stale.dat"), "stale").unwrap();

        let source_path = format!("{}/", source_dir.path().to_str().unwrap());
        let target_path = format!("{}/", target_dir.to_str().unwrap());
        let mut args = vec!["s3sync", "--allow-both-local-storage", "--delete"];
        args.extend_from_slice(extra_args);
        args.extend_from_slice(&[&source_path, &target_path]);
        let config = Config::try_from(parse_from_args(args).unwrap()).unwrap();

        let mut pipeline = Pipeline::new(config, create_pipeline_cancellation_token()).await;
        pipeline.run().await;

        assert_eq!(
            pipeline.has_error(),
            pipeline.get_error_messages().is_some()
        );
        pipeline.get_error_messages()
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn delete_succeeds_when_exclude_regex_covers_a_dangling_symlink() {
        init_dummy_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        let error_messages = run_delete_with_dangling_symlink(
            &["--filter-exclude-regex", "^cache/"],
            target_dir.path(),
        )
        .await;

        assert!(error_messages.is_none(), "{error_messages:?}");
        assert!(target_dir.path().join("file.dat").exists());
        assert!(target_dir.path().join("cache").join("keep.dat").exists());
        assert!(target_dir.path().join("cache").join("tmp.dat").exists());
        assert!(!target_dir.path().join("stale.dat").exists());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn delete_fails_when_exclude_regex_does_not_cover_a_dangling_symlink() {
        init_dummy_tracing_subscriber();

        // cache/keep.dat is not excluded, so it would be deleted although the disk that holds it
        // in the source may only be unmounted: the sync fails before deleting anything.
        let target_dir = tempfile::tempdir().unwrap();
        let error_messages = run_delete_with_dangling_symlink(
            &["--filter-exclude-regex", "^cache/tmp"],
            target_dir.path(),
        )
        .await
        .unwrap();

        // The source listing has left the symlink to the delete stage.
        assert_eq!(error_messages.len(), 1);
        assert!(
            error_messages[0].contains(r#""cache/keep.dat" would be deleted"#),
            "{error_messages:?}"
        );
        assert!(target_dir.path().join("cache").join("keep.dat").exists());
        assert!(target_dir.path().join("cache").join("tmp.dat").exists());
        assert!(target_dir.path().join("stale.dat").exists());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn delete_fails_on_a_dangling_symlink_with_delete_excluded() {
        init_dummy_tracing_subscriber();

        let target_dir = tempfile::tempdir().unwrap();
        let error_messages = run_delete_with_dangling_symlink(
            &["--filter-exclude-regex", "^cache/", "--delete-excluded"],
            target_dir.path(),
        )
        .await
        .unwrap();

        // The source listing fails at once.
        assert_eq!(error_messages.len(), 1);
        assert!(error_messages[0].contains("list(): "), "{error_messages:?}");
        assert!(target_dir.path().join("cache").join("keep.dat").exists());
        assert!(target_dir.path().join("stale.dat").exists());
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env()
                    .or_else(|_| EnvFilter::try_new("dummy=trace"))
                    .unwrap(),
            )
            .try_init();
    }
}
