use std::fmt::Write;

use sqlx::error::BoxDynError;

/// PostgreSQL numeric_send uses four network-order 16-bit fields followed
/// by base-10000 digits. Render the declared scale, including trailing zeros,
/// without passing through a floating point or fixed-precision decimal type.
pub(super) fn decimal_text(bytes: &[u8]) -> Result<String, BoxDynError> {
    let [nh, nl, wh, wl, sh, sl, dh, dl, digits @ ..] = bytes else {
        return Err("missing NUMERIC header".into());
    };
    let count = usize::from(u16::from_be_bytes([*nh, *nl]));
    let weight = i32::from(i16::from_be_bytes([*wh, *wl]));
    let scale = usize::from(u16::from_be_bytes([*dh, *dl]));
    let sign = u16::from_be_bytes([*sh, *sl]);
    if digits.len() != count * 2 || scale > 0x3fff {
        return Err("invalid NUMERIC length or scale".into());
    }
    let mut text = match sign {
        0x0000 => String::new(),
        0x4000 => String::from("-"),
        0xc000 if count == 0 => return Ok("NaN".into()),
        0xd000 if count == 0 => return Ok("Infinity".into()),
        0xf000 if count == 0 => return Ok("-Infinity".into()),
        _ => return Err("invalid NUMERIC sign".into()),
    };
    // The weight is the power of 10000 of the first digit. PostgreSQL
    // omits leading and trailing zero groups, on either side of the point.
    let fractional_groups = scale.div_ceil(4) as i32;
    if count > 0 && weight + fractional_groups + 1 < count as i32 {
        return Err("NUMERIC digits exceed declared scale".into());
    }
    let highest = weight.max(0);
    for power in (-fractional_groups..=highest).rev() {
        let index = weight - power;
        let digit = if (0..count as i32).contains(&index) {
            let i = index as usize * 2;
            u16::from_be_bytes([digits[i], digits[i + 1]])
        } else {
            0
        };
        if digit >= 10_000 {
            return Err("invalid NUMERIC digit".into());
        }
        if power == -1 {
            text.push('.');
        }
        if power == highest {
            write!(text, "{digit}")?;
        } else {
            write!(text, "{digit:04}")?;
        }
    }
    let end = text.len() - (fractional_groups as usize * 4 - scale);
    if !text[end..].bytes().all(|b| b == b'0') {
        return Err("NUMERIC would lose precision".into());
    }
    text.truncate(end);
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_preserves_scale_and_implicit_groups() {
        let decode = |words: &[u16]| {
            decimal_text(
                &words
                    .iter()
                    .flat_map(|w| w.to_be_bytes())
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(decode(&[0, 0, 0, 2]).unwrap(), "0.00");
        assert_eq!(decode(&[1, 2, 0, 3, 12]).unwrap(), "1200000000.000");
        assert_eq!(decode(&[1, 65534, 0x4000, 7, 1230]).unwrap(), "-0.0000123");
        assert_eq!(decode(&[0, 0, 0xc000, 0]).unwrap(), "NaN");
        assert!(decode(&[1, 0, 0, 0, 10000]).is_err());
        assert!(decode(&[1, 0, 0, 0]).is_err());
        assert!(decode(&[1, 65535, 0, 1, 1234]).is_err());
    }
}
