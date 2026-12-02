use crate::*;

pub use decoder::TradeDecoder;
pub use encoder::TradeEncoder;

pub use crate::SBE_SCHEMA_ID;
pub use crate::SBE_SCHEMA_VERSION;
pub use crate::SBE_SEMANTIC_VERSION;

pub const SBE_BLOCK_LENGTH: u16 = 87;
pub const SBE_TEMPLATE_ID: u16 = 201;

pub mod encoder {
    use super::*;
    use message_header_codec::*;

    #[derive(Debug, Default)]
    pub struct TradeEncoder<'a> {
        buf: WriteBuf<'a>,
        initial_offset: usize,
        offset: usize,
        limit: usize,
    }

    impl<'a> Writer<'a> for TradeEncoder<'a> {
        #[inline]
        fn get_buf_mut(&mut self) -> &mut WriteBuf<'a> {
            &mut self.buf
        }
    }

    impl<'a> Encoder<'a> for TradeEncoder<'a> {
        #[inline]
        fn get_limit(&self) -> usize {
            self.limit
        }

        #[inline]
        fn set_limit(&mut self, limit: usize) {
            self.limit = limit;
        }
    }

    impl<'a> TradeEncoder<'a> {
        pub fn wrap(mut self, buf: WriteBuf<'a>, offset: usize) -> Self {
            let limit = offset + SBE_BLOCK_LENGTH as usize;
            self.buf = buf;
            self.initial_offset = offset;
            self.offset = offset;
            self.limit = limit;
            self
        }

        #[inline]
        pub const fn encoded_length(&self) -> usize {
            self.limit - self.offset
        }

        #[inline]
        pub fn header(self, offset: usize) -> MessageHeaderEncoder<Self> {
            let mut header = MessageHeaderEncoder::default().wrap(self, offset);
            header.block_length(SBE_BLOCK_LENGTH);
            header.template_id(SBE_TEMPLATE_ID);
            header.schema_id(SBE_SCHEMA_ID);
            header.version(SBE_SCHEMA_VERSION);
            header
        }

        /// primitive field 'streamEpoch'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 0
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn stream_epoch(&mut self, value: u64) -> &mut Self {
            let offset = self.offset;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'packetSequence'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 8
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn packet_sequence(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 8;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'walSequence'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 16
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn wal_sequence(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 16;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'eventIndex'
        /// - min value: 0
        /// - max value: 4294967294
        /// - null value: 0xffffffff_u32
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 24
        /// - encodedLength: 4
        /// - version: 0
        #[inline]
        pub fn event_index(&mut self, value: u32) -> &mut Self {
            let offset = self.offset + 24;
            self.get_buf_mut().put_u32_at(offset, value);
            self
        }

        /// primitive field 'marketId'
        /// - min value: 0
        /// - max value: 65534
        /// - null value: 0xffff_u16
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 28
        /// - encodedLength: 2
        /// - version: 0
        #[inline]
        pub fn market_id(&mut self, value: u16) -> &mut Self {
            let offset = self.offset + 28;
            self.get_buf_mut().put_u16_at(offset, value);
            self
        }

        /// REQUIRED enum
        #[inline]
        pub fn aggressor_side(&mut self, value: side::Side) -> &mut Self {
            let offset = self.offset + 30;
            self.get_buf_mut().put_u8_at(offset, value as u8);
            self
        }

        /// primitive field 'makerVenueId'
        /// - min value: 0
        /// - max value: 4294967294
        /// - null value: 0xffffffff_u32
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 31
        /// - encodedLength: 4
        /// - version: 0
        #[inline]
        pub fn maker_venue_id(&mut self, value: u32) -> &mut Self {
            let offset = self.offset + 31;
            self.get_buf_mut().put_u32_at(offset, value);
            self
        }

        /// primitive field 'makerOrderSequence'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 35
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn maker_order_sequence(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 35;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'takerVenueId'
        /// - min value: 0
        /// - max value: 4294967294
        /// - null value: 0xffffffff_u32
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 43
        /// - encodedLength: 4
        /// - version: 0
        #[inline]
        pub fn taker_venue_id(&mut self, value: u32) -> &mut Self {
            let offset = self.offset + 43;
            self.get_buf_mut().put_u32_at(offset, value);
            self
        }

        /// primitive field 'takerOrderSequence'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 47
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn taker_order_sequence(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 47;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'price'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 55
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn price(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 55;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'quantity'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 63
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn quantity(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 63;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'makerRemainingQuantity'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 71
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn maker_remaining_quantity(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 71;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'executedAtMillis'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 79
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn executed_at_millis(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 79;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }
    }
} // end encoder

pub mod decoder {
    use super::*;
    use message_header_codec::*;

    #[derive(Clone, Copy, Debug, Default)]
    pub struct TradeDecoder<'a> {
        buf: ReadBuf<'a>,
        initial_offset: usize,
        offset: usize,
        limit: usize,
        pub acting_block_length: u16,
        pub acting_version: u16,
    }

    impl ActingVersion for TradeDecoder<'_> {
        #[inline]
        fn acting_version(&self) -> u16 {
            self.acting_version
        }
    }

    impl<'a> Reader<'a> for TradeDecoder<'a> {
        #[inline]
        fn get_buf(&self) -> &ReadBuf<'a> {
            &self.buf
        }
    }

    impl<'a> Decoder<'a> for TradeDecoder<'a> {
        #[inline]
        fn get_limit(&self) -> usize {
            self.limit
        }

        #[inline]
        fn set_limit(&mut self, limit: usize) {
            self.limit = limit;
        }
    }

    impl<'a> TradeDecoder<'a> {
        pub fn wrap(
            mut self,
            buf: ReadBuf<'a>,
            offset: usize,
            acting_block_length: u16,
            acting_version: u16,
        ) -> Self {
            let limit = offset + acting_block_length as usize;
            self.buf = buf;
            self.initial_offset = offset;
            self.offset = offset;
            self.limit = limit;
            self.acting_block_length = acting_block_length;
            self.acting_version = acting_version;
            self
        }

        #[inline]
        pub const fn encoded_length(&self) -> usize {
            self.limit - self.offset
        }

        #[inline]
        pub fn header(self, mut header: MessageHeaderDecoder<ReadBuf<'a>>, offset: usize) -> Self {
            debug_assert_eq!(SBE_TEMPLATE_ID, header.template_id());
            let acting_block_length = header.block_length();
            let acting_version = header.version();

            self.wrap(
                header.parent().unwrap(),
                offset + message_header_codec::ENCODED_LENGTH,
                acting_block_length,
                acting_version,
            )
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn stream_epoch(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn packet_sequence(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 8)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn wal_sequence(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 16)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn event_index(&self) -> u32 {
            self.get_buf().get_u32_at(self.offset + 24)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn market_id(&self) -> u16 {
            self.get_buf().get_u16_at(self.offset + 28)
        }

        /// REQUIRED enum
        #[inline]
        pub fn aggressor_side(&self) -> side::Side {
            self.get_buf().get_u8_at(self.offset + 30).into()
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn maker_venue_id(&self) -> u32 {
            self.get_buf().get_u32_at(self.offset + 31)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn maker_order_sequence(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 35)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn taker_venue_id(&self) -> u32 {
            self.get_buf().get_u32_at(self.offset + 43)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn taker_order_sequence(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 47)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn price(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 55)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn quantity(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 63)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn maker_remaining_quantity(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 71)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn executed_at_millis(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 79)
        }
    }
} // end decoder
