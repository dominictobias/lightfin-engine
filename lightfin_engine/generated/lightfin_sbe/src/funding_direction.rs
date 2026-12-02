#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum FundingDirection {
    Deposit = 0x1_u8,
    Withdrawal = 0x2_u8,
    #[default]
    NullVal = 0xff_u8,
}
impl From<u8> for FundingDirection {
    #[inline]
    fn from(v: u8) -> Self {
        match v {
            0x1_u8 => Self::Deposit,
            0x2_u8 => Self::Withdrawal,
            _ => Self::NullVal,
        }
    }
}
impl From<FundingDirection> for u8 {
    #[inline]
    fn from(v: FundingDirection) -> Self {
        match v {
            FundingDirection::Deposit => 0x1_u8,
            FundingDirection::Withdrawal => 0x2_u8,
            FundingDirection::NullVal => 0xff_u8,
        }
    }
}
impl core::str::FromStr for FundingDirection {
    type Err = ();

    #[inline]
    fn from_str(v: &str) -> core::result::Result<Self, Self::Err> {
        match v {
            "Deposit" => Ok(Self::Deposit),
            "Withdrawal" => Ok(Self::Withdrawal),
            _ => Ok(Self::NullVal),
        }
    }
}
impl core::fmt::Display for FundingDirection {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Deposit => write!(f, "Deposit"),
            Self::Withdrawal => write!(f, "Withdrawal"),
            Self::NullVal => write!(f, "NullVal"),
        }
    }
}
