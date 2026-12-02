#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum TimeInForce {
    GoodTilCancelled = 0x1_u8,
    ImmediateOrCancel = 0x2_u8,
    FillOrKill = 0x3_u8,
    #[default]
    NullVal = 0xff_u8,
}
impl From<u8> for TimeInForce {
    #[inline]
    fn from(v: u8) -> Self {
        match v {
            0x1_u8 => Self::GoodTilCancelled,
            0x2_u8 => Self::ImmediateOrCancel,
            0x3_u8 => Self::FillOrKill,
            _ => Self::NullVal,
        }
    }
}
impl From<TimeInForce> for u8 {
    #[inline]
    fn from(v: TimeInForce) -> Self {
        match v {
            TimeInForce::GoodTilCancelled => 0x1_u8,
            TimeInForce::ImmediateOrCancel => 0x2_u8,
            TimeInForce::FillOrKill => 0x3_u8,
            TimeInForce::NullVal => 0xff_u8,
        }
    }
}
impl core::str::FromStr for TimeInForce {
    type Err = ();

    #[inline]
    fn from_str(v: &str) -> core::result::Result<Self, Self::Err> {
        match v {
            "GoodTilCancelled" => Ok(Self::GoodTilCancelled),
            "ImmediateOrCancel" => Ok(Self::ImmediateOrCancel),
            "FillOrKill" => Ok(Self::FillOrKill),
            _ => Ok(Self::NullVal),
        }
    }
}
impl core::fmt::Display for TimeInForce {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::GoodTilCancelled => write!(f, "GoodTilCancelled"),
            Self::ImmediateOrCancel => write!(f, "ImmediateOrCancel"),
            Self::FillOrKill => write!(f, "FillOrKill"),
            Self::NullVal => write!(f, "NullVal"),
        }
    }
}
