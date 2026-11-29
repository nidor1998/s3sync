use byte_unit::Byte;
use std::str::FromStr;

const UNDER_MIN_VALUE: &str = "must be greater than or equal to 5MiB";
const OVER_MAX_VALUE: &str = "must be smaller than or equal to 5GiB";

const MIN_VALUE: u128 = 5 * 1024 * 1024;
const MAX_VALUE: u128 = 5 * 1024 * 1024 * 1024;

const UNDER_MIN_BANDWIDTH: &str = "must be greater than or equal to 1MiB";
const OVER_MAX_BANDWIDTH: &str = "must be smaller than or equal to 100GiB";

const MIN_BANDWIDTH: u128 = 1024 * 1024;
const MAX_BANDWIDTH: u128 = 100 * 1024 * 1024 * 1024;

const OVER_U64_MAX_VALUE: &str = "must be smaller than or equal to 18446744073709551615 bytes";

fn to_u64(byte: Byte) -> Result<u64, String> {
    u64::try_from(byte.as_u128()).map_err(|_| OVER_U64_MAX_VALUE.to_string())
}

pub fn check_human_bytes(value: &str) -> Result<String, String> {
    let result = Byte::from_str(value).map_err(|e| e.to_string())?;

    if result.as_u128() < MIN_VALUE {
        return Err(UNDER_MIN_VALUE.to_string());
    }
    if result.as_u128() > MAX_VALUE {
        return Err(OVER_MAX_VALUE.to_string());
    }

    Ok(value.to_string())
}

pub fn check_human_bytes_without_low_limit(value: &str) -> Result<String, String> {
    let result = Byte::from_str(value).map_err(|e| e.to_string())?;

    if result.as_u128() > MAX_VALUE {
        return Err(OVER_MAX_VALUE.to_string());
    }

    Ok(value.to_string())
}

pub fn parse_human_bytes(value: &str) -> Result<u64, String> {
    check_human_bytes(value)?;

    let result = Byte::from_str(value).map_err(|e| e.to_string())?;
    to_u64(result)
}

#[allow(dead_code)]
pub fn parse_human_bytes_without_low_limit(value: &str) -> Result<u64, String> {
    check_human_bytes_without_low_limit(value)?;

    let result = Byte::from_str(value).map_err(|e| e.to_string())?;
    Ok(result.as_u64())
}

pub fn check_human_bytes_without_limit(value: &str) -> Result<String, String> {
    let result = Byte::from_str(value).map_err(|e| e.to_string())?;
    to_u64(result)?;

    Ok(value.to_string())
}

pub fn parse_human_bytes_without_limit(value: &str) -> Result<u64, String> {
    check_human_bytes_without_limit(value)?;

    let result = Byte::from_str(value).map_err(|e| e.to_string())?;
    to_u64(result)
}

pub fn check_human_bandwidth(value: &str) -> Result<String, String> {
    let result = Byte::from_str(value).map_err(|e| e.to_string())?;

    if result.as_u128() < MIN_BANDWIDTH {
        return Err(UNDER_MIN_BANDWIDTH.to_string());
    }
    if result.as_u128() > MAX_BANDWIDTH {
        return Err(OVER_MAX_BANDWIDTH.to_string());
    }

    Ok(value.to_string())
}

pub fn parse_human_bandwidth(value: &str) -> Result<u64, String> {
    check_human_bandwidth(value)?;

    let result = Byte::from_str(value).map_err(|e| e.to_string())?;
    to_u64(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_valid_value() {
        init_dummy_tracing_subscriber();

        check_human_bytes("5MiB").unwrap();
        check_human_bytes("5242880").unwrap();
        check_human_bytes("5GiB").unwrap();
        check_human_bytes("5368709120").unwrap();
        check_human_bytes("8MiB").unwrap();
    }

    #[test]
    fn check_valid_value_without_limit() {
        init_dummy_tracing_subscriber();

        check_human_bytes_without_limit("0").unwrap();
        check_human_bytes_without_limit("1KiB").unwrap();
        check_human_bytes_without_limit("1KB").unwrap();
        check_human_bytes_without_limit("1024").unwrap();
        check_human_bytes_without_limit("5MiB").unwrap();
        check_human_bytes_without_limit("5242880").unwrap();
        check_human_bytes_without_limit("5GiB").unwrap();
        check_human_bytes_without_limit("5368709120").unwrap();
        check_human_bytes_without_limit("8MiB").unwrap();
        check_human_bytes_without_limit("10GiB").unwrap();
        check_human_bytes_without_limit("1TiB").unwrap();
    }

    #[test]
    fn check_valid_bandwidth() {
        init_dummy_tracing_subscriber();

        check_human_bandwidth("500MiB").unwrap();
        check_human_bandwidth("5242880").unwrap();
        check_human_bandwidth("1GiB").unwrap();
        check_human_bandwidth("5368709120").unwrap();
        check_human_bandwidth("10GiB").unwrap();
    }

    #[test]
    fn check_invalid_value() {
        init_dummy_tracing_subscriber();

        let result = check_human_bytes("524287a");
        assert!(result.is_err());

        let result = check_human_bytes("5Zib");
        assert!(result.is_err());
    }

    #[test]
    fn check_invalid_value_without_limit() {
        init_dummy_tracing_subscriber();

        let result = check_human_bytes_without_limit("524287a");
        assert!(result.is_err());

        let result = check_human_bytes_without_limit("5Zib");
        assert!(result.is_err());
    }

    #[test]
    fn check_over_u64_value_without_limit() {
        init_dummy_tracing_subscriber();

        // 15EiB fits in u64, 16EiB (= 2^64) and above do not.
        assert_eq!(
            parse_human_bytes_without_limit("15EiB").unwrap(),
            15 * 1024 * 1024 * 1024 * 1024 * 1024 * 1024
        );
        assert_eq!(
            parse_human_bytes_without_limit(&u64::MAX.to_string()).unwrap(),
            u64::MAX
        );

        // Rejected with an error, never a panic (byte-unit itself rejects them unless its u128
        // feature is enabled, and then to_u64() does).
        for value in ["16EiB", "17EiB", "18446744073709551616", "1ZiB"] {
            assert!(
                check_human_bytes_without_limit(value).is_err(),
                "value = {value}"
            );
            assert!(
                parse_human_bytes_without_limit(value).is_err(),
                "value = {value}"
            );
        }
    }

    #[test]
    fn to_u64_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(to_u64(Byte::from_u64(0)).unwrap(), 0);
        assert_eq!(to_u64(Byte::from_u64(u64::MAX)).unwrap(), u64::MAX);
    }

    #[test]
    fn check_invalid_bandwidth() {
        init_dummy_tracing_subscriber();

        let result = check_human_bandwidth("524287a");
        assert!(result.is_err());

        let result = check_human_bandwidth("5Zib");
        assert!(result.is_err());
    }

    #[test]
    fn check_under_min_value() {
        init_dummy_tracing_subscriber();

        let result = check_human_bytes("5242879");
        assert!(result.is_err());

        if let Err(e) = result {
            assert_eq!(e, UNDER_MIN_VALUE);
        }
    }

    #[test]
    fn check_over_max_value() {
        init_dummy_tracing_subscriber();

        let result = check_human_bytes("5368709121");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), OVER_MAX_VALUE);

        let result = check_human_bytes("5Eib");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), OVER_MAX_VALUE);
    }

    #[test]
    fn check_under_min_bandwidth() {
        init_dummy_tracing_subscriber();

        let result = check_human_bandwidth("1048575");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), UNDER_MIN_BANDWIDTH);
    }

    #[test]
    fn check_over_max_bandwidth() {
        init_dummy_tracing_subscriber();

        let result = check_human_bandwidth("107374182401");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), OVER_MAX_BANDWIDTH);

        let result = check_human_bandwidth("5Eib");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), OVER_MAX_BANDWIDTH);
    }

    #[test]
    fn parse_valid_value() {
        init_dummy_tracing_subscriber();

        assert_eq!(8 * 1024 * 1024, parse_human_bytes("8MiB").unwrap());
        assert_eq!(5 * 1024 * 1024, parse_human_bytes("5242880").unwrap());
    }

    #[test]
    fn parse_valid_value_without_limit() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            8 * 1024 * 1024,
            parse_human_bytes_without_limit("8MiB").unwrap()
        );
        assert_eq!(
            5 * 1024 * 1024,
            parse_human_bytes_without_limit("5242880").unwrap()
        );
        assert_eq!(
            10 * 1024 * 1024 * 1024,
            parse_human_bytes_without_limit("10GiB").unwrap()
        );
    }

    #[test]
    fn parse_invalid_value() {
        init_dummy_tracing_subscriber();

        let result = parse_human_bytes("524287a");
        assert!(result.is_err());

        let result = parse_human_bytes("5Zib");
        assert!(result.is_err());
    }

    #[test]
    fn parse_invalid_value_without_limit() {
        init_dummy_tracing_subscriber();

        let result = parse_human_bytes_without_limit("524287a");
        assert!(result.is_err());

        let result = parse_human_bytes_without_limit("5Zib");
        assert!(result.is_err());
    }

    #[test]
    fn parse_under_min_value() {
        init_dummy_tracing_subscriber();

        let result = parse_human_bytes("5242879");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), UNDER_MIN_VALUE);
    }

    #[test]
    fn parse_without_min_limit() {
        init_dummy_tracing_subscriber();

        let result = parse_human_bytes_without_low_limit("0");
        assert!(result.is_ok());
        assert_eq!(0, result.unwrap());
    }

    #[test]
    fn parse_without_min_limit_error() {
        init_dummy_tracing_subscriber();

        let result = parse_human_bytes_without_low_limit("6GiB");
        assert!(result.is_err());
    }

    #[test]
    fn parse_over_max_value() {
        init_dummy_tracing_subscriber();

        let result = parse_human_bytes("5368709121");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), OVER_MAX_VALUE);
    }

    #[test]
    fn parse_valid_bandwidth() {
        init_dummy_tracing_subscriber();

        assert_eq!(100 * 1024 * 1024, parse_human_bandwidth("100MiB").unwrap());
        assert_eq!(
            10 * 1024 * 1024 * 1024,
            parse_human_bandwidth("10GiB").unwrap()
        );
    }

    #[test]
    fn parse_invalid_bandwidth() {
        init_dummy_tracing_subscriber();

        let result = parse_human_bandwidth("524287a");
        assert!(result.is_err());
    }

    #[test]
    fn parse_under_min_bandwidth() {
        init_dummy_tracing_subscriber();

        let result = parse_human_bandwidth("1048575");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), UNDER_MIN_BANDWIDTH);
    }

    #[test]
    fn parse_over_max_bandwidth() {
        init_dummy_tracing_subscriber();

        let result = parse_human_bandwidth("107374182401");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), OVER_MAX_BANDWIDTH);
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("dummy=trace")
            .try_init();
    }
}
