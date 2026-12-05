#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum ClearingMode {
    Spot = 0x1_u8,
    VenueCleared = 0x2_u8,
    #[default]
    NullVal = 0xff_u8,
}
impl From<u8> for ClearingMode {
    #[inline]
    fn from(v: u8) -> Self {
        match v {
            0x1_u8 => Self::Spot,
            0x2_u8 => Self::VenueCleared,
            _ => Self::NullVal,
        }
    }
}
impl From<ClearingMode> for u8 {
    #[inline]
    fn from(v: ClearingMode) -> Self {
        match v {
            ClearingMode::Spot => 0x1_u8,
            ClearingMode::VenueCleared => 0x2_u8,
            ClearingMode::NullVal => 0xff_u8,
        }
    }
}
impl core::str::FromStr for ClearingMode {
    type Err = ();

    #[inline]
    fn from_str(v: &str) -> core::result::Result<Self, Self::Err> {
        match v {
            "Spot" => Ok(Self::Spot),
            "VenueCleared" => Ok(Self::VenueCleared),
            _ => Ok(Self::NullVal),
        }
    }
}
impl core::fmt::Display for ClearingMode {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Spot => write!(f, "Spot"),
            Self::VenueCleared => write!(f, "VenueCleared"),
            Self::NullVal => write!(f, "NullVal"),
        }
    }
}
