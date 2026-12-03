#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum ProtocolErrorCode {
    Malformed = 0x1_u8,
    UnsupportedVersion = 0x2_u8,
    UnsupportedMessage = 0x3_u8,
    InvalidField = 0x4_u8,
    EngineUnavailable = 0x5_u8,
    OutcomeExpired = 0x6_u8,
    Unauthorized = 0x7_u8,
    #[default]
    NullVal = 0xff_u8,
}
impl From<u8> for ProtocolErrorCode {
    #[inline]
    fn from(v: u8) -> Self {
        match v {
            0x1_u8 => Self::Malformed,
            0x2_u8 => Self::UnsupportedVersion,
            0x3_u8 => Self::UnsupportedMessage,
            0x4_u8 => Self::InvalidField,
            0x5_u8 => Self::EngineUnavailable,
            0x6_u8 => Self::OutcomeExpired,
            0x7_u8 => Self::Unauthorized,
            _ => Self::NullVal,
        }
    }
}
impl From<ProtocolErrorCode> for u8 {
    #[inline]
    fn from(v: ProtocolErrorCode) -> Self {
        match v {
            ProtocolErrorCode::Malformed => 0x1_u8,
            ProtocolErrorCode::UnsupportedVersion => 0x2_u8,
            ProtocolErrorCode::UnsupportedMessage => 0x3_u8,
            ProtocolErrorCode::InvalidField => 0x4_u8,
            ProtocolErrorCode::EngineUnavailable => 0x5_u8,
            ProtocolErrorCode::OutcomeExpired => 0x6_u8,
            ProtocolErrorCode::Unauthorized => 0x7_u8,
            ProtocolErrorCode::NullVal => 0xff_u8,
        }
    }
}
impl core::str::FromStr for ProtocolErrorCode {
    type Err = ();

    #[inline]
    fn from_str(v: &str) -> core::result::Result<Self, Self::Err> {
        match v {
            "Malformed" => Ok(Self::Malformed),
            "UnsupportedVersion" => Ok(Self::UnsupportedVersion),
            "UnsupportedMessage" => Ok(Self::UnsupportedMessage),
            "InvalidField" => Ok(Self::InvalidField),
            "EngineUnavailable" => Ok(Self::EngineUnavailable),
            "OutcomeExpired" => Ok(Self::OutcomeExpired),
            "Unauthorized" => Ok(Self::Unauthorized),
            _ => Ok(Self::NullVal),
        }
    }
}
impl core::fmt::Display for ProtocolErrorCode {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Malformed => write!(f, "Malformed"),
            Self::UnsupportedVersion => write!(f, "UnsupportedVersion"),
            Self::UnsupportedMessage => write!(f, "UnsupportedMessage"),
            Self::InvalidField => write!(f, "InvalidField"),
            Self::EngineUnavailable => write!(f, "EngineUnavailable"),
            Self::OutcomeExpired => write!(f, "OutcomeExpired"),
            Self::Unauthorized => write!(f, "Unauthorized"),
            Self::NullVal => write!(f, "NullVal"),
        }
    }
}
