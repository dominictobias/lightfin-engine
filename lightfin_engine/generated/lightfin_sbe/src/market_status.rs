#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum MarketStatus {
    Active = 0x1_u8,
    Paused = 0x2_u8,
    Retired = 0x3_u8,
    #[default]
    NullVal = 0xff_u8,
}
impl From<u8> for MarketStatus {
    #[inline]
    fn from(v: u8) -> Self {
        match v {
            0x1_u8 => Self::Active,
            0x2_u8 => Self::Paused,
            0x3_u8 => Self::Retired,
            _ => Self::NullVal,
        }
    }
}
impl From<MarketStatus> for u8 {
    #[inline]
    fn from(v: MarketStatus) -> Self {
        match v {
            MarketStatus::Active => 0x1_u8,
            MarketStatus::Paused => 0x2_u8,
            MarketStatus::Retired => 0x3_u8,
            MarketStatus::NullVal => 0xff_u8,
        }
    }
}
impl core::str::FromStr for MarketStatus {
    type Err = ();

    #[inline]
    fn from_str(v: &str) -> core::result::Result<Self, Self::Err> {
        match v {
            "Active" => Ok(Self::Active),
            "Paused" => Ok(Self::Paused),
            "Retired" => Ok(Self::Retired),
            _ => Ok(Self::NullVal),
        }
    }
}
impl core::fmt::Display for MarketStatus {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Active => write!(f, "Active"),
            Self::Paused => write!(f, "Paused"),
            Self::Retired => write!(f, "Retired"),
            Self::NullVal => write!(f, "NullVal"),
        }
    }
}
