#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum LiquidityRole {
    Maker = 0x1_u8,
    Taker = 0x2_u8,
    #[default]
    NullVal = 0xff_u8,
}
impl From<u8> for LiquidityRole {
    #[inline]
    fn from(v: u8) -> Self {
        match v {
            0x1_u8 => Self::Maker,
            0x2_u8 => Self::Taker,
            _ => Self::NullVal,
        }
    }
}
impl From<LiquidityRole> for u8 {
    #[inline]
    fn from(v: LiquidityRole) -> Self {
        match v {
            LiquidityRole::Maker => 0x1_u8,
            LiquidityRole::Taker => 0x2_u8,
            LiquidityRole::NullVal => 0xff_u8,
        }
    }
}
impl core::str::FromStr for LiquidityRole {
    type Err = ();

    #[inline]
    fn from_str(v: &str) -> core::result::Result<Self, Self::Err> {
        match v {
            "Maker" => Ok(Self::Maker),
            "Taker" => Ok(Self::Taker),
            _ => Ok(Self::NullVal),
        }
    }
}
impl core::fmt::Display for LiquidityRole {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Maker => write!(f, "Maker"),
            Self::Taker => write!(f, "Taker"),
            Self::NullVal => write!(f, "NullVal"),
        }
    }
}
