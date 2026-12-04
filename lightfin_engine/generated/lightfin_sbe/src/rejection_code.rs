#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum RejectionCode {
    UnknownMarket = 0x1_u8,
    InvalidPrice = 0x2_u8,
    InvalidQuantity = 0x3_u8,
    BelowMinimumSize = 0x4_u8,
    AboveMaximumQty = 0x5_u8,
    OutsidePriceCollar = 0x6_u8,
    InsufficientFunds = 0x7_u8,
    DuplicateOrder = 0x8_u8,
    OrderNotFound = 0x9_u8,
    NotOrderOwner = 0xa_u8,
    OrderCapacity = 0xb_u8,
    PriceLevelCapacity = 0xc_u8,
    WouldTakeLiquidity = 0xd_u8,
    NotFillable = 0xe_u8,
    InvalidOrderOptions = 0xf_u8,
    InvalidAmount = 0x10_u8,
    BalanceOverflow = 0x11_u8,
    OrderWorkLimit = 0x12_u8,
    MarketUnavailable = 0x13_u8,
    DuplicateMarket = 0x14_u8,
    InvalidMarketDefinition = 0x15_u8,
    InvalidMarketTransition = 0x16_u8,
    MarketHasOpenOrders = 0x17_u8,
    #[default]
    NullVal = 0xff_u8,
}
impl From<u8> for RejectionCode {
    #[inline]
    fn from(v: u8) -> Self {
        match v {
            0x1_u8 => Self::UnknownMarket,
            0x2_u8 => Self::InvalidPrice,
            0x3_u8 => Self::InvalidQuantity,
            0x4_u8 => Self::BelowMinimumSize,
            0x5_u8 => Self::AboveMaximumQty,
            0x6_u8 => Self::OutsidePriceCollar,
            0x7_u8 => Self::InsufficientFunds,
            0x8_u8 => Self::DuplicateOrder,
            0x9_u8 => Self::OrderNotFound,
            0xa_u8 => Self::NotOrderOwner,
            0xb_u8 => Self::OrderCapacity,
            0xc_u8 => Self::PriceLevelCapacity,
            0xd_u8 => Self::WouldTakeLiquidity,
            0xe_u8 => Self::NotFillable,
            0xf_u8 => Self::InvalidOrderOptions,
            0x10_u8 => Self::InvalidAmount,
            0x11_u8 => Self::BalanceOverflow,
            0x12_u8 => Self::OrderWorkLimit,
            0x13_u8 => Self::MarketUnavailable,
            0x14_u8 => Self::DuplicateMarket,
            0x15_u8 => Self::InvalidMarketDefinition,
            0x16_u8 => Self::InvalidMarketTransition,
            0x17_u8 => Self::MarketHasOpenOrders,
            _ => Self::NullVal,
        }
    }
}
impl From<RejectionCode> for u8 {
    #[inline]
    fn from(v: RejectionCode) -> Self {
        match v {
            RejectionCode::UnknownMarket => 0x1_u8,
            RejectionCode::InvalidPrice => 0x2_u8,
            RejectionCode::InvalidQuantity => 0x3_u8,
            RejectionCode::BelowMinimumSize => 0x4_u8,
            RejectionCode::AboveMaximumQty => 0x5_u8,
            RejectionCode::OutsidePriceCollar => 0x6_u8,
            RejectionCode::InsufficientFunds => 0x7_u8,
            RejectionCode::DuplicateOrder => 0x8_u8,
            RejectionCode::OrderNotFound => 0x9_u8,
            RejectionCode::NotOrderOwner => 0xa_u8,
            RejectionCode::OrderCapacity => 0xb_u8,
            RejectionCode::PriceLevelCapacity => 0xc_u8,
            RejectionCode::WouldTakeLiquidity => 0xd_u8,
            RejectionCode::NotFillable => 0xe_u8,
            RejectionCode::InvalidOrderOptions => 0xf_u8,
            RejectionCode::InvalidAmount => 0x10_u8,
            RejectionCode::BalanceOverflow => 0x11_u8,
            RejectionCode::OrderWorkLimit => 0x12_u8,
            RejectionCode::MarketUnavailable => 0x13_u8,
            RejectionCode::DuplicateMarket => 0x14_u8,
            RejectionCode::InvalidMarketDefinition => 0x15_u8,
            RejectionCode::InvalidMarketTransition => 0x16_u8,
            RejectionCode::MarketHasOpenOrders => 0x17_u8,
            RejectionCode::NullVal => 0xff_u8,
        }
    }
}
impl core::str::FromStr for RejectionCode {
    type Err = ();

    #[inline]
    fn from_str(v: &str) -> core::result::Result<Self, Self::Err> {
        match v {
            "UnknownMarket" => Ok(Self::UnknownMarket),
            "InvalidPrice" => Ok(Self::InvalidPrice),
            "InvalidQuantity" => Ok(Self::InvalidQuantity),
            "BelowMinimumSize" => Ok(Self::BelowMinimumSize),
            "AboveMaximumQty" => Ok(Self::AboveMaximumQty),
            "OutsidePriceCollar" => Ok(Self::OutsidePriceCollar),
            "InsufficientFunds" => Ok(Self::InsufficientFunds),
            "DuplicateOrder" => Ok(Self::DuplicateOrder),
            "OrderNotFound" => Ok(Self::OrderNotFound),
            "NotOrderOwner" => Ok(Self::NotOrderOwner),
            "OrderCapacity" => Ok(Self::OrderCapacity),
            "PriceLevelCapacity" => Ok(Self::PriceLevelCapacity),
            "WouldTakeLiquidity" => Ok(Self::WouldTakeLiquidity),
            "NotFillable" => Ok(Self::NotFillable),
            "InvalidOrderOptions" => Ok(Self::InvalidOrderOptions),
            "InvalidAmount" => Ok(Self::InvalidAmount),
            "BalanceOverflow" => Ok(Self::BalanceOverflow),
            "OrderWorkLimit" => Ok(Self::OrderWorkLimit),
            "MarketUnavailable" => Ok(Self::MarketUnavailable),
            "DuplicateMarket" => Ok(Self::DuplicateMarket),
            "InvalidMarketDefinition" => Ok(Self::InvalidMarketDefinition),
            "InvalidMarketTransition" => Ok(Self::InvalidMarketTransition),
            "MarketHasOpenOrders" => Ok(Self::MarketHasOpenOrders),
            _ => Ok(Self::NullVal),
        }
    }
}
impl core::fmt::Display for RejectionCode {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::UnknownMarket => write!(f, "UnknownMarket"),
            Self::InvalidPrice => write!(f, "InvalidPrice"),
            Self::InvalidQuantity => write!(f, "InvalidQuantity"),
            Self::BelowMinimumSize => write!(f, "BelowMinimumSize"),
            Self::AboveMaximumQty => write!(f, "AboveMaximumQty"),
            Self::OutsidePriceCollar => write!(f, "OutsidePriceCollar"),
            Self::InsufficientFunds => write!(f, "InsufficientFunds"),
            Self::DuplicateOrder => write!(f, "DuplicateOrder"),
            Self::OrderNotFound => write!(f, "OrderNotFound"),
            Self::NotOrderOwner => write!(f, "NotOrderOwner"),
            Self::OrderCapacity => write!(f, "OrderCapacity"),
            Self::PriceLevelCapacity => write!(f, "PriceLevelCapacity"),
            Self::WouldTakeLiquidity => write!(f, "WouldTakeLiquidity"),
            Self::NotFillable => write!(f, "NotFillable"),
            Self::InvalidOrderOptions => write!(f, "InvalidOrderOptions"),
            Self::InvalidAmount => write!(f, "InvalidAmount"),
            Self::BalanceOverflow => write!(f, "BalanceOverflow"),
            Self::OrderWorkLimit => write!(f, "OrderWorkLimit"),
            Self::MarketUnavailable => write!(f, "MarketUnavailable"),
            Self::DuplicateMarket => write!(f, "DuplicateMarket"),
            Self::InvalidMarketDefinition => write!(f, "InvalidMarketDefinition"),
            Self::InvalidMarketTransition => write!(f, "InvalidMarketTransition"),
            Self::MarketHasOpenOrders => write!(f, "MarketHasOpenOrders"),
            Self::NullVal => write!(f, "NullVal"),
        }
    }
}
