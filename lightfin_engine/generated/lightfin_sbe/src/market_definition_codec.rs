use crate::*;

pub use decoder::MarketDefinitionDecoder;
pub use encoder::MarketDefinitionEncoder;

pub const ENCODED_LENGTH: usize = 123;

pub mod encoder {
    use super::*;

    #[derive(Debug, Default)]
    pub struct MarketDefinitionEncoder<P> {
        parent: Option<P>,
        offset: usize,
    }

    impl<'a, P> Writer<'a> for MarketDefinitionEncoder<P>
    where
        P: Writer<'a> + Default,
    {
        #[inline]
        fn get_buf_mut(&mut self) -> &mut WriteBuf<'a> {
            if let Some(parent) = self.parent.as_mut() {
                parent.get_buf_mut()
            } else {
                panic!("parent was None")
            }
        }
    }

    impl<'a, P> MarketDefinitionEncoder<P>
    where
        P: Writer<'a> + Default,
    {
        pub fn wrap(mut self, parent: P, offset: usize) -> Self {
            self.parent = Some(parent);
            self.offset = offset;
            self
        }

        /// parent fns
        #[inline]
        pub fn parent(&mut self) -> SbeResult<P> {
            self.parent.take().ok_or(SbeErr::ParentNotSet)
        }

        /// primitive field 'marketId'
        /// - min value: 0
        /// - max value: 65534
        /// - null value: 0xffff_u16
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 0
        /// - encodedLength: 2
        /// - version: 0
        #[inline]
        pub fn market_id(&mut self, value: u16) -> &mut Self {
            let offset = self.offset;
            self.get_buf_mut().put_u16_at(offset, value);
            self
        }

        #[inline]
        pub fn symbol_at(&mut self, index: usize, value: u8) -> &mut Self {
            let offset = self.offset + 2;
            let buf = self.get_buf_mut();
            buf.put_u8_at(offset + index, value);
            self
        }

        /// primitive array field 'symbol'
        /// - min value: 0
        /// - max value: 254
        /// - null value: 0xff_u8
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 2
        /// - encodedLength: 24
        /// - version: 0
        #[inline]
        pub fn symbol(&mut self, value: &[u8]) -> &mut Self {
            debug_assert_eq!(24, value.len());
            let offset = self.offset + 2;
            let buf = self.get_buf_mut();
            buf.put_slice_at(offset, value);
            self
        }

        /// primitive array field 'symbol' from an Iterator
        /// - min value: 0
        /// - max value: 254
        /// - null value: 0xff_u8
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 2
        /// - encodedLength: 24
        /// - version: 0
        #[inline]
        pub fn symbol_from_iter(&mut self, iter: impl Iterator<Item = u8>) -> &mut Self {
            let offset = self.offset + 2;
            let buf = self.get_buf_mut();
            for (i, v) in iter.enumerate() {
                buf.put_u8_at(offset + i, v);
            }
            self
        }

        /// primitive array field 'symbol' with zero padding
        /// - min value: 0
        /// - max value: 254
        /// - null value: 0xff_u8
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 2
        /// - encodedLength: 24
        /// - version: 0
        #[inline]
        pub fn symbol_zero_padded(&mut self, value: &[u8]) -> &mut Self {
            let iter = value
                .iter()
                .copied()
                .chain(std::iter::repeat(0_u8))
                .take(24);
            self.symbol_from_iter(iter);
            self
        }

        /// primitive field 'baseAssetId'
        /// - min value: 0
        /// - max value: 4294967294
        /// - null value: 0xffffffff_u32
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 26
        /// - encodedLength: 4
        /// - version: 0
        #[inline]
        pub fn base_asset_id(&mut self, value: u32) -> &mut Self {
            let offset = self.offset + 26;
            self.get_buf_mut().put_u32_at(offset, value);
            self
        }

        #[inline]
        pub fn base_symbol_at(&mut self, index: usize, value: u8) -> &mut Self {
            let offset = self.offset + 30;
            let buf = self.get_buf_mut();
            buf.put_u8_at(offset + index, value);
            self
        }

        /// primitive array field 'baseSymbol'
        /// - min value: 0
        /// - max value: 254
        /// - null value: 0xff_u8
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 30
        /// - encodedLength: 16
        /// - version: 0
        #[inline]
        pub fn base_symbol(&mut self, value: &[u8]) -> &mut Self {
            debug_assert_eq!(16, value.len());
            let offset = self.offset + 30;
            let buf = self.get_buf_mut();
            buf.put_slice_at(offset, value);
            self
        }

        /// primitive array field 'baseSymbol' from an Iterator
        /// - min value: 0
        /// - max value: 254
        /// - null value: 0xff_u8
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 30
        /// - encodedLength: 16
        /// - version: 0
        #[inline]
        pub fn base_symbol_from_iter(&mut self, iter: impl Iterator<Item = u8>) -> &mut Self {
            let offset = self.offset + 30;
            let buf = self.get_buf_mut();
            for (i, v) in iter.enumerate() {
                buf.put_u8_at(offset + i, v);
            }
            self
        }

        /// primitive array field 'baseSymbol' with zero padding
        /// - min value: 0
        /// - max value: 254
        /// - null value: 0xff_u8
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 30
        /// - encodedLength: 16
        /// - version: 0
        #[inline]
        pub fn base_symbol_zero_padded(&mut self, value: &[u8]) -> &mut Self {
            let iter = value
                .iter()
                .copied()
                .chain(std::iter::repeat(0_u8))
                .take(16);
            self.base_symbol_from_iter(iter);
            self
        }

        /// primitive field 'quoteAssetId'
        /// - min value: 0
        /// - max value: 4294967294
        /// - null value: 0xffffffff_u32
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 46
        /// - encodedLength: 4
        /// - version: 0
        #[inline]
        pub fn quote_asset_id(&mut self, value: u32) -> &mut Self {
            let offset = self.offset + 46;
            self.get_buf_mut().put_u32_at(offset, value);
            self
        }

        #[inline]
        pub fn quote_symbol_at(&mut self, index: usize, value: u8) -> &mut Self {
            let offset = self.offset + 50;
            let buf = self.get_buf_mut();
            buf.put_u8_at(offset + index, value);
            self
        }

        /// primitive array field 'quoteSymbol'
        /// - min value: 0
        /// - max value: 254
        /// - null value: 0xff_u8
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 50
        /// - encodedLength: 16
        /// - version: 0
        #[inline]
        pub fn quote_symbol(&mut self, value: &[u8]) -> &mut Self {
            debug_assert_eq!(16, value.len());
            let offset = self.offset + 50;
            let buf = self.get_buf_mut();
            buf.put_slice_at(offset, value);
            self
        }

        /// primitive array field 'quoteSymbol' from an Iterator
        /// - min value: 0
        /// - max value: 254
        /// - null value: 0xff_u8
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 50
        /// - encodedLength: 16
        /// - version: 0
        #[inline]
        pub fn quote_symbol_from_iter(&mut self, iter: impl Iterator<Item = u8>) -> &mut Self {
            let offset = self.offset + 50;
            let buf = self.get_buf_mut();
            for (i, v) in iter.enumerate() {
                buf.put_u8_at(offset + i, v);
            }
            self
        }

        /// primitive array field 'quoteSymbol' with zero padding
        /// - min value: 0
        /// - max value: 254
        /// - null value: 0xff_u8
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 50
        /// - encodedLength: 16
        /// - version: 0
        #[inline]
        pub fn quote_symbol_zero_padded(&mut self, value: &[u8]) -> &mut Self {
            let iter = value
                .iter()
                .copied()
                .chain(std::iter::repeat(0_u8))
                .take(16);
            self.quote_symbol_from_iter(iter);
            self
        }

        /// primitive field 'tickSize'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 66
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn tick_size(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 66;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'lotSize'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 74
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn lot_size(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 74;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'minOrderSize'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 82
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn min_order_size(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 82;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'maxOrderQuantity'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 90
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn max_order_quantity(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 90;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'minPrice'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 98
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn min_price(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 98;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'maxPrice'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 106
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn max_price(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 106;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'maxOrders'
        /// - min value: 0
        /// - max value: 4294967294
        /// - null value: 0xffffffff_u32
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 114
        /// - encodedLength: 4
        /// - version: 0
        #[inline]
        pub fn max_orders(&mut self, value: u32) -> &mut Self {
            let offset = self.offset + 114;
            self.get_buf_mut().put_u32_at(offset, value);
            self
        }

        /// primitive field 'maxPriceLevels'
        /// - min value: 0
        /// - max value: 4294967294
        /// - null value: 0xffffffff_u32
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 118
        /// - encodedLength: 4
        /// - version: 0
        #[inline]
        pub fn max_price_levels(&mut self, value: u32) -> &mut Self {
            let offset = self.offset + 118;
            self.get_buf_mut().put_u32_at(offset, value);
            self
        }

        /// REQUIRED enum
        #[inline]
        pub fn clearing(&mut self, value: clearing_mode::ClearingMode) -> &mut Self {
            let offset = self.offset + 122;
            self.get_buf_mut().put_u8_at(offset, value as u8);
            self
        }

        /// Set all optional fields to their null values.
        #[inline]
        pub fn nullify_optional_fields(&mut self) -> &mut Self {
            self
        }
    }
} // end encoder mod

pub mod decoder {
    use super::*;

    #[derive(Debug, Default)]
    pub struct MarketDefinitionDecoder<P> {
        parent: Option<P>,
        offset: usize,
    }

    impl<'a, P> ActingVersion for MarketDefinitionDecoder<P>
    where
        P: Reader<'a> + ActingVersion + Default,
    {
        #[inline]
        fn acting_version(&self) -> u16 {
            self.parent.as_ref().unwrap().acting_version()
        }
    }

    impl<'a, P> Reader<'a> for MarketDefinitionDecoder<P>
    where
        P: Reader<'a> + Default,
    {
        #[inline]
        fn get_buf(&self) -> &ReadBuf<'a> {
            self.parent.as_ref().expect("parent missing").get_buf()
        }
    }

    impl<'a, P> MarketDefinitionDecoder<P>
    where
        P: Reader<'a> + Default,
    {
        pub fn wrap(mut self, parent: P, offset: usize) -> Self {
            self.parent = Some(parent);
            self.offset = offset;
            self
        }

        #[inline]
        pub fn parent(&mut self) -> SbeResult<P> {
            self.parent.take().ok_or(SbeErr::ParentNotSet)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn market_id(&self) -> u16 {
            self.get_buf().get_u16_at(self.offset)
        }

        #[inline]
        pub fn symbol(&self) -> [u8; 24] {
            let buf = self.get_buf();
            ReadBuf::get_bytes_at(buf.data, self.offset + 2)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn base_asset_id(&self) -> u32 {
            self.get_buf().get_u32_at(self.offset + 26)
        }

        #[inline]
        pub fn base_symbol(&self) -> [u8; 16] {
            let buf = self.get_buf();
            ReadBuf::get_bytes_at(buf.data, self.offset + 30)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn quote_asset_id(&self) -> u32 {
            self.get_buf().get_u32_at(self.offset + 46)
        }

        #[inline]
        pub fn quote_symbol(&self) -> [u8; 16] {
            let buf = self.get_buf();
            ReadBuf::get_bytes_at(buf.data, self.offset + 50)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn tick_size(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 66)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn lot_size(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 74)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn min_order_size(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 82)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn max_order_quantity(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 90)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn min_price(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 98)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn max_price(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 106)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn max_orders(&self) -> u32 {
            self.get_buf().get_u32_at(self.offset + 114)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn max_price_levels(&self) -> u32 {
            self.get_buf().get_u32_at(self.offset + 118)
        }

        /// REQUIRED enum
        #[inline]
        pub fn clearing(&self) -> clearing_mode::ClearingMode {
            self.get_buf().get_u8_at(self.offset + 122).into()
        }
    }
} // end decoder mod
