use crate::lua::lua_script_callback_engine::LuaScriptCallbackEngine;
use crate::types::event_callback::{EventCallback, EventData};
use anyhow::Result;
use async_trait::async_trait;
use tracing::warn;

pub struct LuaEventCallback {
    lua: LuaScriptCallbackEngine,
}

impl LuaEventCallback {
    #[allow(clippy::new_without_default)]
    pub fn new(
        memory_limit: usize,
        allow_lua_os_library: bool,
        unsafe_lua: bool,
        callback_timeout_milliseconds: u64,
    ) -> Self {
        let lua = if unsafe_lua {
            LuaScriptCallbackEngine::unsafe_new(memory_limit, callback_timeout_milliseconds)
        } else if allow_lua_os_library {
            LuaScriptCallbackEngine::new(memory_limit, callback_timeout_milliseconds)
        } else {
            LuaScriptCallbackEngine::new_without_os_io_libs(
                memory_limit,
                callback_timeout_milliseconds,
            )
        };

        Self { lua }
    }

    pub fn load_and_compile(&mut self, script_path: &str) -> Result<()> {
        let lua_script = std::fs::read(script_path)?;
        self.lua.load_and_compile(&String::from_utf8(lua_script)?)
    }

    fn build_event_table(&self, event_data: &EventData) -> mlua::Result<mlua::Table> {
        let table = self.lua.get_engine().create_table()?;
        table.set("event_type", event_data.event_type.bits())?;
        table.set("dry_run", event_data.dry_run)?;
        table.set("key", event_data.key.clone())?;
        table.set("source_version_id", event_data.source_version_id.clone())?;
        table.set("target_version_id", event_data.target_version_id.clone())?;
        table.set(
            "source_last_modified",
            event_data.source_last_modified.map(|dt| dt.to_string()),
        )?;
        table.set(
            "target_last_modified",
            event_data.target_last_modified.map(|dt| dt.to_string()),
        )?;
        table.set("source_size", event_data.source_size)?;
        table.set("target_size", event_data.target_size)?;
        table.set(
            "checksum_algorithm",
            event_data
                .checksum_algorithm
                .as_ref()
                .map(|alg| alg.to_string()),
        )?;
        table.set("source_checksum", event_data.source_checksum.clone())?;
        table.set("target_checksum", event_data.target_checksum.clone())?;
        table.set("source_etag", event_data.source_etag.clone())?;
        table.set("target_etag", event_data.target_etag.clone())?;
        table.set(
            "source_content_type",
            event_data.source_content_type.clone(),
        )?;
        table.set(
            "source_user_defined_metadata",
            event_data.source_user_defined_metadata.clone(),
        )?;
        table.set("source_tagging", event_data.source_tagging.clone())?;
        table.set("byte_written", event_data.byte_written)?;
        table.set("upload_id", event_data.upload_id.clone())?;
        table.set("part_number", event_data.part_number)?;
        table.set("message", event_data.message.clone())?;
        table.set("stats_transferred_byte", event_data.stats_transferred_byte)?;
        table.set(
            "stats_transferred_byte_per_sec",
            event_data.stats_transferred_byte_per_sec,
        )?;
        table.set(
            "stats_transferred_object",
            event_data.stats_transferred_object,
        )?;
        table.set(
            "stats_transferred_object_per_sec",
            event_data.stats_transferred_object_per_sec,
        )?;
        table.set("stats_etag_verified", event_data.stats_etag_verified)?;
        table.set("stats_etag_mismatch", event_data.stats_etag_mismatch)?;
        table.set(
            "stats_checksum_verified",
            event_data.stats_checksum_verified,
        )?;
        table.set(
            "stats_checksum_mismatch",
            event_data.stats_checksum_mismatch,
        )?;
        table.set("annotation_name", event_data.annotation_name.clone())?;
        table.set("stats_deleted", event_data.stats_deleted)?;
        table.set("stats_skipped", event_data.stats_skipped)?;
        table.set("stats_error", event_data.stats_error)?;
        table.set("stats_warning", event_data.stats_warning)?;
        table.set("stats_duration_sec", event_data.stats_duration_sec)?;

        Ok(table)
    }
}

#[async_trait]
impl EventCallback for LuaEventCallback {
    async fn on_event(&mut self, event_data: EventData) {
        let event_data_lua = match self.build_event_table(&event_data) {
            Ok(table) => table,
            Err(e) => {
                warn!("Failed to build Lua event data table: {}", e);
                return;
            }
        };

        self.lua.reset_deadline();

        let func: mlua::Result<mlua::Function> = self.lua.get_engine().globals().get("on_event");
        if let Err(e) = func {
            warn!("Lua function 'on_event' not found: {}", e);
            return;
        }

        let func_result: mlua::Result<()> = func.unwrap().call_async(event_data_lua).await;
        if let Err(e) = func_result {
            warn!("Error executing Lua event callback: {}", e);
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::event_callback::{EventData, EventType};
    use aws_sdk_s3::types::ChecksumAlgorithm;

    #[tokio::test]
    async fn create_callback() {
        let _callback = LuaEventCallback::new(8 * 1024 * 1024, false, false, 0);
        let _callback = LuaEventCallback::new(8 * 1024 * 1024, true, false, 0);
        let _callback = LuaEventCallback::new(0, true, true, 0);
    }

    #[tokio::test]
    async fn on_event_with_all_fields() {
        let mut callback = LuaEventCallback::new(8 * 1024 * 1024, false, false, 5000);
        callback
            .load_and_compile("./test_data/script/event_callback.lua")
            .unwrap();

        // A populated checksum_algorithm exercises the field-conversion closures.
        let mut event_data = EventData::new(EventType::SYNC_COMPLETE);
        event_data.key = Some("key1".to_string());
        event_data.checksum_algorithm = Some(ChecksumAlgorithm::Sha256);
        event_data.source_last_modified = Some(aws_sdk_s3::primitives::DateTime::from_secs(1));
        event_data.target_last_modified = Some(aws_sdk_s3::primitives::DateTime::from_secs(2));
        event_data.source_size = Some(6);
        event_data.target_size = Some(6);

        callback.on_event(event_data).await;
    }

    #[tokio::test]
    async fn on_event_does_not_panic_when_memory_limit_exhausted() {
        let mut callback = LuaEventCallback::new(8 * 1024 * 1024, false, false, 5000);
        callback
            .load_and_compile("./test_data/script/event_callback.lua")
            .unwrap();

        // Leave almost no headroom so building the event table fails.
        let engine = callback.lua.get_engine();
        engine.gc_collect().unwrap();
        engine.gc_collect().unwrap();
        engine.set_memory_limit(engine.used_memory()).unwrap();
        assert!(engine.create_table().is_err());

        let mut event_data = EventData::new(EventType::SYNC_COMPLETE);
        event_data.key = Some("key1".to_string());

        callback.on_event(event_data).await;
    }
}
