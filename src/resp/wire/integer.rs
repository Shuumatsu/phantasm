/// 严格按 RESP 的 `-?[0-9]+` 解析（前导零合法，与 Redis 一致），溢出判为非法。
pub(crate) fn parse_decimal(text: &[u8]) -> Option<i64> {
    let (negative, digits) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, text),
    };
    if digits.is_empty() {
        return None;
    }

    let mut magnitude: i64 = 0;
    for &byte in digits {
        let digit = byte.checked_sub(b'0').filter(|digit| *digit <= 9)?;
        magnitude = magnitude.checked_mul(10)?.checked_add(i64::from(digit))?;
    }

    Some(if negative { -magnitude } else { magnitude })
}

#[cfg(test)]
mod tests {
    use super::parse_decimal;

    #[test]
    fn accepts_plain_decimals() {
        assert_eq!(parse_decimal(b"0"), Some(0));
        assert_eq!(parse_decimal(b"7"), Some(7));
        assert_eq!(parse_decimal(b"1234567890"), Some(1_234_567_890));
        assert_eq!(parse_decimal(b"-1"), Some(-1));
        assert_eq!(parse_decimal(b"007"), Some(7), "RESP 允许前导零");
    }

    #[test]
    fn rejects_non_canonical_forms() {
        assert_eq!(parse_decimal(b""), None);
        assert_eq!(parse_decimal(b"-"), None);
        assert_eq!(parse_decimal(b"+5"), None, "RESP 不允许前导加号");
        assert_eq!(parse_decimal(b" 5"), None);
        assert_eq!(parse_decimal(b"5 "), None);
        assert_eq!(parse_decimal(b"5x"), None);
        assert_eq!(parse_decimal(b"1.5"), None);
        assert_eq!(parse_decimal(b"1-2"), None);
    }

    #[test]
    fn rejects_overflow_instead_of_wrapping() {
        assert_eq!(parse_decimal(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_decimal(b"9223372036854775808"), None);
        assert_eq!(parse_decimal(b"99999999999999999999999999"), None);
    }
}
