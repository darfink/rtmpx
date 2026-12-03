use crate::amf0::{Amf0Object, Amf0Value};

/// Enhanced RTMP structural validation policy.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum EnhancedValidationMode {
    /// Reject malformed Enhanced FLV structures and invalid capability fields.
    #[default]
    Strict,
    /// Keep malformed or unknown Enhanced media as opaque bytes.
    Passthrough,
}

impl std::str::FromStr for EnhancedValidationMode {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "strict" => Ok(Self::Strict),
            "passthrough" => Ok(Self::Passthrough),
            _ => Err("validation mode must be strict or passthrough"),
        }
    }
}

/// Enhanced RTMP fields retained from an AMF0 `connect` object.
///
/// Unknown properties are retained separately so callers can inspect them,
/// but [`Self::forwardable_properties`] deliberately excludes connection-local
/// values such as `tcUrl` and `flashVer`.
#[derive(Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct EnhancedCapabilities {
    pub caps_ex: Option<Amf0Value>,
    pub four_cc_list: Option<Amf0Value>,
    pub video_four_cc_info_map: Option<Amf0Value>,
    pub audio_four_cc_info_map: Option<Amf0Value>,
    pub video_function: Option<Amf0Value>,
    pub audio_function: Option<Amf0Value>,
    pub unknown_properties: Amf0Object,
    /// Known capability fields retained opaquely in passthrough mode because
    /// their AMF shape was invalid.
    pub invalid_fields: Vec<String>,
}

impl EnhancedCapabilities {
    pub const FIELD_NAMES: [&'static str; 6] = [
        "fourCcList",
        "videoFourCcInfoMap",
        "audioFourCcInfoMap",
        "capsEx",
        "videoFunction",
        "audioFunction",
    ];

    /// Extract capability fields and retain all remaining properties.
    pub fn from_connect_properties(properties: &Amf0Object) -> Self {
        let mut value = Self {
            caps_ex: properties.get("capsEx").cloned(),
            four_cc_list: properties.get("fourCcList").cloned(),
            video_four_cc_info_map: properties.get("videoFourCcInfoMap").cloned(),
            audio_four_cc_info_map: properties.get("audioFourCcInfoMap").cloned(),
            video_function: properties.get("videoFunction").cloned(),
            audio_function: properties.get("audioFunction").cloned(),
            unknown_properties: properties.clone(),
            invalid_fields: Vec::new(),
        };
        for name in Self::FIELD_NAMES {
            // shift_remove, not remove: the remainder is forwarded to the
            // backend and its property order is part of what gets re-encoded.
            value.unknown_properties.shift_remove(name);
        }
        value
    }

    /// Extract and validate capability fields according to the session mode.
    pub fn parse(properties: &Amf0Object, mode: EnhancedValidationMode) -> Result<Self, String> {
        let mut value = Self::from_connect_properties(properties);
        for (name, valid) in [
            (
                "capsEx",
                value
                    .caps_ex
                    .as_ref()
                    .is_none_or(|value| valid_mask(value, 0x0f)),
            ),
            (
                "fourCcList",
                value.four_cc_list.as_ref().is_none_or(valid_four_cc_list),
            ),
            (
                "videoFourCcInfoMap",
                value
                    .video_four_cc_info_map
                    .as_ref()
                    .is_none_or(valid_four_cc_info_map),
            ),
            (
                "audioFourCcInfoMap",
                value
                    .audio_four_cc_info_map
                    .as_ref()
                    .is_none_or(valid_four_cc_info_map),
            ),
            (
                "videoFunction",
                value
                    .video_function
                    .as_ref()
                    .is_none_or(|value| valid_mask(value, 0x0f)),
            ),
            (
                "audioFunction",
                value.audio_function.as_ref().is_none_or(valid_u32),
            ),
        ] {
            if !valid {
                value.invalid_fields.push(name.to_owned());
            }
        }
        if mode == EnhancedValidationMode::Strict && !value.invalid_fields.is_empty() {
            return Err(format!(
                "invalid Enhanced RTMP connect field shapes: {}",
                value.invalid_fields.join(", ")
            ));
        }
        Ok(value)
    }

    /// Capability fields safe to forward on a new RTMP connection.
    pub fn forwardable_properties(&self) -> Amf0Object {
        let mut properties = Amf0Object::new();
        for (name, value) in [
            ("capsEx", self.caps_ex.as_ref()),
            ("fourCcList", self.four_cc_list.as_ref()),
            ("videoFourCcInfoMap", self.video_four_cc_info_map.as_ref()),
            ("audioFourCcInfoMap", self.audio_four_cc_info_map.as_ref()),
            ("videoFunction", self.video_function.as_ref()),
            ("audioFunction", self.audio_function.as_ref()),
        ] {
            if let Some(value) = value {
                properties.insert(name.to_owned(), value.clone());
            }
        }
        properties
    }

    /// Whether the client advertised Enhanced RTMP support in its `connect`.
    ///
    /// Add server capability fields to the connect `_result` only when this is
    /// `true`. In Enhanced RTMP the server states its support in answer to the
    /// client's advertisement. Some legacy encoders, such as the Blackmagic ATEM
    /// Mini Pro, disconnect when a reply carries capability fields they did not
    /// ask for.
    ///
    /// `fourCcList`, `videoFourCcInfoMap`, `audioFourCcInfoMap` and `capsEx`
    /// count in any shape. Only an Enhanced RTMP client sends them.
    ///
    /// `videoFunction` and `audioFunction` predate Enhanced RTMP, because
    /// Flash-era clients send them. So `audioFunction` never counts, and
    /// `videoFunction` counts only when it is an unsigned 32-bit integer that
    /// sets a flag Enhanced RTMP added: HDR (`0x2`), metadata frames (`0x4`) or
    /// large-scale tile (`0x8`). Client seek (`0x1`) is a Flash-era flag. Other
    /// bits do not count, but they do not cancel those flags either.
    ///
    /// This method reads the values as extracted and does not validate them.
    /// After [`Self::from_connect_properties`], or [`Self::parse`] in
    /// [`EnhancedValidationMode::Passthrough`], a malformed field such as
    /// `fourCcList: null` or `videoFunction: 0x12` still counts, and
    /// `invalid_fields` names it. [`EnhancedValidationMode::Strict`] parsing
    /// rejects both before this method can run.
    pub fn advertises_enhanced_rtmp(&self) -> bool {
        self.four_cc_list.is_some()
            || self.video_four_cc_info_map.is_some()
            || self.audio_four_cc_info_map.is_some()
            || self.caps_ex.is_some()
            || self
                .video_function
                .as_ref()
                .is_some_and(sets_enhanced_video_function)
    }
}

/// The `videoFunction` flags Enhanced RTMP added: HDR (`0x2`), metadata frames
/// (`0x4`) and large-scale tile (`0x8`).
const ENHANCED_VIDEO_FUNCTION_FLAGS: u32 = 0x0e;

fn sets_enhanced_video_function(value: &Amf0Value) -> bool {
    valid_u32(value)
        && matches!(value, Amf0Value::Number(flags) if (*flags as u32) & ENHANCED_VIDEO_FUNCTION_FLAGS != 0)
}

fn valid_four_cc_list(value: &Amf0Value) -> bool {
    let Amf0Value::StrictArray(values) = value else {
        return false;
    };
    values.iter().all(|value| match value {
        Amf0Value::Utf8String(value) => value == "*" || value.len() == 4,
        _ => false,
    })
}

fn valid_four_cc_info_map(value: &Amf0Value) -> bool {
    let Amf0Value::Object(values) = value else {
        return false;
    };
    values
        .iter()
        .all(|(four_cc, flags)| (four_cc == "*" || four_cc.len() == 4) && valid_mask(flags, 0x07))
}

fn valid_mask(value: &Amf0Value, allowed_bits: u32) -> bool {
    valid_u32(value)
        && matches!(value, Amf0Value::Number(value) if (*value as u32) & !allowed_bits == 0)
}

fn valid_u32(value: &Amf0Value) -> bool {
    matches!(
        value,
        Amf0Value::Number(value)
            if value.is_finite()
                && value.fract() == 0.0
                && (0.0..=f64::from(u32::MAX)).contains(value)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn does_not_forward_connection_specific_properties() {
        let properties = Amf0Object::from([
            ("capsEx".into(), Amf0Value::Number(1.0)),
            (
                "tcUrl".into(),
                Amf0Value::Utf8String("rtmp://edge/live".into()),
            ),
        ]);
        let capabilities = EnhancedCapabilities::from_connect_properties(&properties);
        assert_eq!(capabilities.forwardable_properties().len(), 1);
        assert!(capabilities.unknown_properties.contains_key("tcUrl"));
    }

    #[test]
    fn validates_known_connect_field_shapes() {
        let properties = Amf0Object::from([("capsEx".into(), Amf0Value::Boolean(true))]);
        assert!(EnhancedCapabilities::parse(&properties, EnhancedValidationMode::Strict).is_err());
        let value =
            EnhancedCapabilities::parse(&properties, EnhancedValidationMode::Passthrough).unwrap();
        assert_eq!(value.invalid_fields, ["capsEx"]);
        assert_eq!(
            value.forwardable_properties().get("capsEx"),
            Some(&Amf0Value::Boolean(true))
        );

        for invalid in [Amf0Value::Number(1.5), Amf0Value::Number(16.0)] {
            let properties = Amf0Object::from([("capsEx".into(), invalid)]);
            assert!(
                EnhancedCapabilities::parse(&properties, EnhancedValidationMode::Strict).is_err()
            );
        }
    }

    fn advertises(properties: Amf0Object) -> bool {
        EnhancedCapabilities::from_connect_properties(&properties).advertises_enhanced_rtmp()
    }

    #[test]
    fn a_legacy_connect_advertises_nothing() {
        // What FMLE and Flash-era encoders send.
        let properties = Amf0Object::from([
            ("app".into(), Amf0Value::Utf8String("live".into())),
            ("flashVer".into(), Amf0Value::Utf8String("FMLE/3.0".into())),
            (
                "tcUrl".into(),
                Amf0Value::Utf8String("rtmp://edge/live".into()),
            ),
            ("audioCodecs".into(), Amf0Value::Number(3575.0)),
            ("videoCodecs".into(), Amf0Value::Number(252.0)),
            ("videoFunction".into(), Amf0Value::Number(1.0)),
            ("audioFunction".into(), Amf0Value::Number(1.0)),
        ]);
        assert!(!advertises(properties));
        assert!(!advertises(Amf0Object::new()));
    }

    #[test]
    fn each_enhanced_field_is_an_advertisement() {
        let fields = [
            (
                "fourCcList",
                Amf0Value::StrictArray(vec![Amf0Value::Utf8String("hvc1".into())]),
            ),
            (
                "videoFourCcInfoMap",
                Amf0Value::Object(Amf0Object::from([("*".into(), Amf0Value::Number(1.0))])),
            ),
            (
                "audioFourCcInfoMap",
                Amf0Value::Object(Amf0Object::from([("Opus".into(), Amf0Value::Number(1.0))])),
            ),
            ("capsEx", Amf0Value::Number(0.0)),
            // A malformed field still comes from a client that knows the name.
            ("fourCcList", Amf0Value::Null),
        ];
        for (name, value) in fields {
            let properties = Amf0Object::from([(name.into(), value.clone())]);
            assert!(advertises(properties), "{name} = {value:?}");
        }
    }

    #[test]
    fn only_enhanced_video_function_flags_are_an_advertisement() {
        let cases = [
            (Amf0Value::Number(0.0), false),
            (Amf0Value::Number(1.0), false),
            (Amf0Value::Number(2.0), true),
            (Amf0Value::Number(3.0), true),
            (Amf0Value::Number(4.0), true),
            (Amf0Value::Number(8.0), true),
            (Amf0Value::Number(15.0), true),
            (Amf0Value::Number(16.0), false),
            (Amf0Value::Number(17.0), false),
            (Amf0Value::Number(18.0), true),
            (Amf0Value::Number(f64::from(u32::MAX)), true),
            // Beyond u32: a saturating cast would turn this into all flags set.
            (Amf0Value::Number(f64::from(u32::MAX) + 1.0), false),
            (Amf0Value::Number(2.5), false),
            (Amf0Value::Number(-2.0), false),
            (Amf0Value::Number(f64::NAN), false),
            (Amf0Value::Number(f64::INFINITY), false),
            (Amf0Value::Utf8String("2".into()), false),
        ];
        for (value, expected) in cases {
            let properties = Amf0Object::from([("videoFunction".into(), value.clone())]);
            assert_eq!(
                advertises(properties),
                expected,
                "videoFunction = {value:?}"
            );
        }
        let audio_only = Amf0Object::from([("audioFunction".into(), Amf0Value::Number(15.0))]);
        assert!(!advertises(audio_only));
    }
}
