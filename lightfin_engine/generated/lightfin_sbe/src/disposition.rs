#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Disposition {
    Filled = 0x1_u8,
    Resting = 0x2_u8,
    PartiallyFilledResting = 0x3_u8,
    Cancelled = 0x4_u8,
    PartiallyFilledCancelled = 0x5_u8,
    #[default]
    NullVal = 0xff_u8,
}
impl From<u8> for Disposition {
    #[inline]
    fn from(v: u8) -> Self {
        match v {
            0x1_u8 => Self::Filled,
            0x2_u8 => Self::Resting,
            0x3_u8 => Self::PartiallyFilledResting,
            0x4_u8 => Self::Cancelled,
            0x5_u8 => Self::PartiallyFilledCancelled,
            _ => Self::NullVal,
        }
    }
}
impl From<Disposition> for u8 {
    #[inline]
    fn from(v: Disposition) -> Self {
        match v {
            Disposition::Filled => 0x1_u8,
            Disposition::Resting => 0x2_u8,
            Disposition::PartiallyFilledResting => 0x3_u8,
            Disposition::Cancelled => 0x4_u8,
            Disposition::PartiallyFilledCancelled => 0x5_u8,
            Disposition::NullVal => 0xff_u8,
        }
    }
}
impl core::str::FromStr for Disposition {
    type Err = ();

    #[inline]
    fn from_str(v: &str) -> core::result::Result<Self, Self::Err> {
        match v {
            "Filled" => Ok(Self::Filled),
            "Resting" => Ok(Self::Resting),
            "PartiallyFilledResting" => Ok(Self::PartiallyFilledResting),
            "Cancelled" => Ok(Self::Cancelled),
            "PartiallyFilledCancelled" => Ok(Self::PartiallyFilledCancelled),
            _ => Ok(Self::NullVal),
        }
    }
}
impl core::fmt::Display for Disposition {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Filled => write!(f, "Filled"),
            Self::Resting => write!(f, "Resting"),
            Self::PartiallyFilledResting => write!(f, "PartiallyFilledResting"),
            Self::Cancelled => write!(f, "Cancelled"),
            Self::PartiallyFilledCancelled => write!(f, "PartiallyFilledCancelled"),
            Self::NullVal => write!(f, "NullVal"),
        }
    }
}
