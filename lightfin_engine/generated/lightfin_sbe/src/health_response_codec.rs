use crate::*;

pub use decoder::HealthResponseDecoder;
pub use encoder::HealthResponseEncoder;

pub use crate::SBE_SCHEMA_ID;
pub use crate::SBE_SCHEMA_VERSION;
pub use crate::SBE_SEMANTIC_VERSION;

pub const SBE_BLOCK_LENGTH: u16 = 87;
pub const SBE_TEMPLATE_ID: u16 = 107;

pub mod encoder {
    use super::*;
    use message_header_codec::*;

    #[derive(Debug, Default)]
    pub struct HealthResponseEncoder<'a> {
        buf: WriteBuf<'a>,
        initial_offset: usize,
        offset: usize,
        limit: usize,
    }

    impl<'a> Writer<'a> for HealthResponseEncoder<'a> {
        #[inline]
        fn get_buf_mut(&mut self) -> &mut WriteBuf<'a> {
            &mut self.buf
        }
    }

    impl<'a> Encoder<'a> for HealthResponseEncoder<'a> {
        #[inline]
        fn get_limit(&self) -> usize {
            self.limit
        }

        #[inline]
        fn set_limit(&mut self, limit: usize) {
            self.limit = limit;
        }
    }

    impl<'a> HealthResponseEncoder<'a> {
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

        /// primitive field 'venueId'
        /// - min value: 0
        /// - max value: 4294967294
        /// - null value: 0xffffffff_u32
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 0
        /// - encodedLength: 4
        /// - version: 0
        #[inline]
        pub fn venue_id(&mut self, value: u32) -> &mut Self {
            let offset = self.offset;
            self.get_buf_mut().put_u32_at(offset, value);
            self
        }

        /// primitive field 'sequence'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 4
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn sequence(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 4;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// REQUIRED enum
        #[inline]
        pub fn ready(&mut self, value: boolean::Boolean) -> &mut Self {
            let offset = self.offset + 12;
            self.get_buf_mut().put_u8_at(offset, value as u8);
            self
        }

        /// REQUIRED enum
        #[inline]
        pub fn poisoned(&mut self, value: boolean::Boolean) -> &mut Self {
            let offset = self.offset + 13;
            self.get_buf_mut().put_u8_at(offset, value as u8);
            self
        }

        /// REQUIRED enum
        #[inline]
        pub fn is_leader(&mut self, value: boolean::Boolean) -> &mut Self {
            let offset = self.offset + 14;
            self.get_buf_mut().put_u8_at(offset, value as u8);
            self
        }

        /// primitive field 'poisonedSequence'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 15
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn poisoned_sequence(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 15;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'appliedThrough'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 23
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn applied_through(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 23;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'committedThrough'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 31
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn committed_through(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 31;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'durableThrough'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 39
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn durable_through(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 39;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'walWriteFailures'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 47
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn wal_write_failures(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 47;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'walQueueRejections'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 55
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn wal_queue_rejections(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 55;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'walFlushes'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 63
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn wal_flushes(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 63;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'term'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 71
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn term(&mut self, value: u64) -> &mut Self {
            let offset = self.offset + 71;
            self.get_buf_mut().put_u64_at(offset, value);
            self
        }

        /// primitive field 'leaderId'
        /// - min value: 0
        /// - max value: -2
        /// - null value: 0xffffffffffffffff_u64
        /// - characterEncoding: null
        /// - semanticType: null
        /// - encodedOffset: 79
        /// - encodedLength: 8
        /// - version: 0
        #[inline]
        pub fn leader_id(&mut self, value: u64) -> &mut Self {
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
    pub struct HealthResponseDecoder<'a> {
        buf: ReadBuf<'a>,
        initial_offset: usize,
        offset: usize,
        limit: usize,
        pub acting_block_length: u16,
        pub acting_version: u16,
    }

    impl ActingVersion for HealthResponseDecoder<'_> {
        #[inline]
        fn acting_version(&self) -> u16 {
            self.acting_version
        }
    }

    impl<'a> Reader<'a> for HealthResponseDecoder<'a> {
        #[inline]
        fn get_buf(&self) -> &ReadBuf<'a> {
            &self.buf
        }
    }

    impl<'a> Decoder<'a> for HealthResponseDecoder<'a> {
        #[inline]
        fn get_limit(&self) -> usize {
            self.limit
        }

        #[inline]
        fn set_limit(&mut self, limit: usize) {
            self.limit = limit;
        }
    }

    impl<'a> HealthResponseDecoder<'a> {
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
        pub fn venue_id(&self) -> u32 {
            self.get_buf().get_u32_at(self.offset)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn sequence(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 4)
        }

        /// REQUIRED enum
        #[inline]
        pub fn ready(&self) -> boolean::Boolean {
            self.get_buf().get_u8_at(self.offset + 12).into()
        }

        /// REQUIRED enum
        #[inline]
        pub fn poisoned(&self) -> boolean::Boolean {
            self.get_buf().get_u8_at(self.offset + 13).into()
        }

        /// REQUIRED enum
        #[inline]
        pub fn is_leader(&self) -> boolean::Boolean {
            self.get_buf().get_u8_at(self.offset + 14).into()
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn poisoned_sequence(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 15)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn applied_through(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 23)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn committed_through(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 31)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn durable_through(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 39)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn wal_write_failures(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 47)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn wal_queue_rejections(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 55)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn wal_flushes(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 63)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn term(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 71)
        }

        /// primitive field - 'REQUIRED'
        #[inline]
        pub fn leader_id(&self) -> u64 {
            self.get_buf().get_u64_at(self.offset + 79)
        }
    }
} // end decoder
