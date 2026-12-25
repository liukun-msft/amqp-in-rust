//! Pure Sans-IO AMQP 1.0 type system, framing, SASL, performatives, and message codec.

pub mod error;
pub mod frame;
pub mod header;
pub mod message;
pub mod performative;
pub mod sasl;
pub mod types;

pub use error::CodecError;
pub use frame::{
    AmqpFrameBody, Frame, FrameType, RawFrame, DEFAULT_MAX_FRAME_SIZE, MIN_MAX_FRAME_SIZE,
};
pub use header::ProtocolHeader;
pub use message::{Message, MessageBody, MessageHeader, MessageProperties};
pub use performative::{
    AmqpError, Attach, Begin, Close, Coordinator, Declare, DeliveryState, Detach, Discharge,
    Disposition, End, Flow, Open, Performative, ReceiverSettleMode, Role, SenderSettleMode, Source,
    Target, Transfer, TxnCommand,
};
pub use sasl::{
    encode_sasl_plain, parse_sasl_plain, SaslChallenge, SaslCode, SaslFrame, SaslInit,
    SaslMechanisms, SaslOutcome, SaslResponse,
};
pub use types::{Descriptor, Value, MAX_COLLECTION_ELEMENTS, MAX_DECODE_DEPTH};

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, Bytes, BytesMut};
    use proptest::prelude::*;

    #[test]
    fn protocol_header_roundtrip_and_invalid() {
        let mut buf = BytesMut::new();
        ProtocolHeader::Amqp10.encode(&mut buf);
        assert_eq!(ProtocolHeader::decode(&buf[..4]).unwrap(), None);
        assert_eq!(
            ProtocolHeader::decode(&buf).unwrap(),
            Some(ProtocolHeader::Amqp10)
        );

        buf.clear();
        ProtocolHeader::Sasl10.encode(&mut buf);
        assert_eq!(
            ProtocolHeader::decode(&buf).unwrap(),
            Some(ProtocolHeader::Sasl10)
        );

        let bad = *b"AMQP\x00\x00\x09\x01"; // AMQP 0-9-1
        assert_eq!(
            ProtocolHeader::decode(&bad),
            Err(CodecError::InvalidProtocolHeader(bad))
        );
    }

    #[test]
    fn compact_format_codes_used() {
        let mut buf = BytesMut::new();
        Value::Uint(0).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x43]);

        buf.clear();
        Value::Uint(42).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x52, 42]);

        buf.clear();
        Value::Ulong(0).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x44]);

        buf.clear();
        Value::Ulong(7).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x53, 7]);

        buf.clear();
        Value::List(vec![]).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x45]);

        buf.clear();
        Value::Boolean(true).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x41]);
        buf.clear();
        Value::Boolean(false).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x42]);
    }

    #[test]
    fn all_primitives_and_compounds_roundtrip() {
        let values = vec![
            Value::Null,
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Ubyte(255),
            Value::Ushort(65535),
            Value::Uint(0),
            Value::Uint(100),
            Value::Uint(1_000_000),
            Value::Ulong(0),
            Value::Ulong(200),
            Value::Ulong(u64::MAX),
            Value::Byte(-128),
            Value::Short(-12345),
            Value::Int(-10),
            Value::Int(100_000),
            Value::Long(-42),
            Value::Long(i64::MAX),
            Value::Float(3.25),
            Value::Double(-9876.54321),
            Value::Decimal32([0x12, 0x34, 0x56, 0x78]),
            Value::Decimal64([1, 2, 3, 4, 5, 6, 7, 8]),
            Value::Decimal128([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
            Value::Char('🦀'),
            Value::Timestamp(1_700_000_000_000),
            Value::Uuid([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
            Value::Binary(Bytes::from_static(b"\xde\xad\xbe\xef")),
            Value::Binary(Bytes::from(vec![0xab; 300])),
            Value::String("hello AMQP 1.0 世界".to_string()),
            Value::String("x".repeat(300)),
            Value::Symbol("amqp:accepted:list".to_string()),
            Value::List(vec![
                Value::Uint(1),
                Value::String("two".to_string()),
                Value::Null,
            ]),
            Value::Map(vec![
                (Value::Symbol("k1".into()), Value::Uint(10)),
                (Value::String("k2".into()), Value::Boolean(true)),
            ]),
            Value::Array(vec![
                Value::Symbol("PLAIN".into()),
                Value::Symbol("ANONYMOUS".into()),
            ]),
            Value::Array(vec![]),
            Value::Described(
                Box::new(Descriptor::Code(0x24)),
                Box::new(Value::List(vec![])),
            ),
            Value::Described(
                Box::new(Descriptor::Name("custom:desc".into())),
                Box::new(Value::Uint(99)),
            ),
        ];

        for v in values {
            let mut buf = BytesMut::new();
            v.encode(&mut buf).unwrap();
            let (decoded, consumed) = Value::decode(&buf).unwrap();
            assert_eq!(consumed, buf.len());
            assert_eq!(decoded, v);
        }
    }

    #[test]
    fn sasl_frames_roundtrip() {
        let frames = vec![
            SaslFrame::Mechanisms(SaslMechanisms {
                sasl_server_mechanisms: vec!["ANONYMOUS".into(), "PLAIN".into()],
            }),
            SaslFrame::Init(SaslInit {
                mechanism: "PLAIN".into(),
                initial_response: Some(encode_sasl_plain("alice", "secret")),
                hostname: Some("localhost".into()),
            }),
            SaslFrame::Challenge(SaslChallenge {
                challenge: Bytes::from_static(b"nonce-123"),
            }),
            SaslFrame::Response(SaslResponse {
                response: Bytes::from_static(b"resp-456"),
            }),
            SaslFrame::Outcome(SaslOutcome {
                code: SaslCode::Ok,
                additional_data: None,
            }),
            SaslFrame::Outcome(SaslOutcome {
                code: SaslCode::Auth,
                additional_data: Some(Bytes::from_static(b"bad creds")),
            }),
        ];

        for sf in frames {
            let frame = Frame::sasl(sf);
            let mut buf = BytesMut::new();
            frame.encode(&mut buf, DEFAULT_MAX_FRAME_SIZE).unwrap();
            let decoded = Frame::decode(&mut buf, DEFAULT_MAX_FRAME_SIZE)
                .unwrap()
                .unwrap();
            assert_eq!(decoded, frame);
            assert!(buf.is_empty());
        }

        let plain = encode_sasl_plain("admin", "p@ss:word");
        assert_eq!(
            parse_sasl_plain(&plain),
            Some(("admin".into(), "p@ss:word".into()))
        );
    }

    #[test]
    fn all_nine_performatives_and_heartbeat_roundtrip() {
        let frames = vec![
            Frame::heartbeat(),
            Frame::amqp(
                0,
                Performative::Open(Box::new(Open {
                    container_id: "broker-1".into(),
                    hostname: Some("127.0.0.1".into()),
                    max_frame_size: Some(65536),
                    channel_max: Some(255),
                    idle_time_out: Some(30_000),
                    offered_capabilities: vec!["ANONYMOUS-RELAY".into()],
                    properties: vec![("product".into(), Value::String("amqp-in-rust".into()))],
                    ..Default::default()
                })),
            ),
            Frame::amqp(
                1,
                Performative::Begin(Begin {
                    remote_channel: Some(0),
                    next_outgoing_id: 1,
                    incoming_window: 2048,
                    outgoing_window: 2048,
                    handle_max: Some(1024),
                    ..Default::default()
                }),
            ),
            Frame::amqp(
                1,
                Performative::Attach(Box::new(Attach {
                    name: "link-orders".into(),
                    handle: 0,
                    role: Role::Sender,
                    snd_settle_mode: Some(SenderSettleMode::Mixed),
                    rcv_settle_mode: Some(ReceiverSettleMode::First),
                    source: Some(Source {
                        address: Some("orders".into()),
                        capabilities: vec!["queue".into()],
                        ..Default::default()
                    }),
                    target: Some(Target {
                        address: Some("orders".into()),
                        capabilities: vec!["queue".into()],
                        ..Default::default()
                    }),
                    coordinator: None,
                    unsettled: vec![],
                    incomplete_unsettled: Some(false),
                    initial_delivery_count: Some(0),
                    max_message_size: Some(1_048_576),
                    offered_capabilities: vec![],
                    desired_capabilities: vec![],
                    properties: vec![],
                })),
            ),
            Frame::amqp(
                1,
                Performative::Flow(Flow {
                    next_incoming_id: Some(1),
                    incoming_window: 2048,
                    next_outgoing_id: 0,
                    outgoing_window: 2048,
                    handle: Some(0),
                    delivery_count: Some(0),
                    link_credit: Some(100),
                    available: Some(5),
                    drain: Some(false),
                    echo: Some(false),
                    properties: vec![],
                }),
            ),
            Frame::transfer(
                1,
                Transfer {
                    handle: 0,
                    delivery_id: Some(0),
                    delivery_tag: Some(Bytes::from_static(b"\x00\x00\x00\x01")),
                    message_format: Some(0),
                    settled: Some(false),
                    more: Some(false),
                    ..Default::default()
                },
                Bytes::from_static(b"raw-payload"),
            ),
            Frame::amqp(
                1,
                Performative::Disposition(Disposition {
                    role: Role::Receiver,
                    first: 0,
                    last: Some(0),
                    settled: Some(true),
                    state: Some(DeliveryState::Accepted),
                    batchable: Some(false),
                }),
            ),
            Frame::amqp(
                1,
                Performative::Disposition(Disposition {
                    role: Role::Receiver,
                    first: 1,
                    last: None,
                    settled: Some(true),
                    state: Some(DeliveryState::Rejected {
                        error: Some(AmqpError::new("amqp:decode-error", "bad payload")),
                    }),
                    batchable: None,
                }),
            ),
            Frame::amqp(
                1,
                Performative::Disposition(Disposition {
                    role: Role::Receiver,
                    first: 2,
                    last: None,
                    settled: Some(true),
                    state: Some(DeliveryState::Modified {
                        delivery_failed: Some(true),
                        undeliverable_here: Some(false),
                        message_annotations: vec![(
                            Value::Symbol("x-retry".into()),
                            Value::Uint(2),
                        )],
                    }),
                    batchable: None,
                }),
            ),
            Frame::amqp(
                1,
                Performative::Detach(Detach {
                    handle: 0,
                    closed: Some(true),
                    error: None,
                }),
            ),
            Frame::amqp(1, Performative::End(End { error: None })),
            Frame::amqp(
                0,
                Performative::Close(Close {
                    error: Some(AmqpError::new("amqp:connection:forced", "shutdown")),
                }),
            ),
        ];

        for f in frames {
            let mut buf = BytesMut::new();
            f.encode(&mut buf, DEFAULT_MAX_FRAME_SIZE).unwrap();
            let decoded = Frame::decode(&mut buf, DEFAULT_MAX_FRAME_SIZE)
                .unwrap()
                .unwrap();
            assert_eq!(decoded, f);
            assert!(buf.is_empty());
        }
    }

    #[test]
    fn message_all_sections_roundtrip() {
        let msg = Message {
            header: Some(MessageHeader {
                durable: Some(true),
                priority: Some(5),
                ttl: Some(15_000),
                first_acquirer: Some(true),
                delivery_count: Some(2),
            }),
            delivery_annotations: vec![(Value::Symbol("x-opt-da".into()), Value::Uint(7))],
            message_annotations: vec![(
                Value::Symbol("x-opt-partition-key".into()),
                Value::String("pk-1".into()),
            )],
            properties: Some(MessageProperties {
                message_id: Some(Value::String("msg-001".into())),
                user_id: Some(Bytes::from_static(b"alice")),
                to: Some("orders".into()),
                subject: Some("order.created".into()),
                reply_to: Some("replies".into()),
                correlation_id: Some(Value::Ulong(42)),
                content_type: Some("application/json".into()),
                content_encoding: Some("utf-8".into()),
                absolute_expiry_time: Some(1_800_000_000_000),
                creation_time: Some(1_700_000_000_000),
                group_id: Some("grp-1".into()),
                group_sequence: Some(1),
                reply_to_group_id: Some("rgrp-1".into()),
            }),
            application_properties: vec![
                ("env".into(), Value::String("dev".into())),
                ("retry".into(), Value::Uint(0)),
            ],
            body: MessageBody::Data(vec![
                Bytes::from_static(b"{\"order\":1}"),
                Bytes::from_static(b"chunk2"),
            ]),
            footer: vec![(
                Value::Symbol("sig".into()),
                Value::Binary(Bytes::from_static(b"ok")),
            )],
        };

        let encoded = msg.to_bytes().unwrap();
        let decoded = Message::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);

        // Also test AmqpSequence and AmqpValue bodies.
        let seq_msg = Message {
            body: MessageBody::AmqpSequence(vec![
                vec![Value::Uint(1), Value::String("a".into())],
                vec![Value::Boolean(true)],
            ]),
            ..Default::default()
        };
        assert_eq!(
            Message::decode(&seq_msg.to_bytes().unwrap()).unwrap(),
            seq_msg
        );

        let val_msg = Message::from_text("hello world");
        assert_eq!(
            Message::decode(&val_msg.to_bytes().unwrap()).unwrap(),
            val_msg
        );
        assert_eq!(val_msg.body_as_utf8().as_deref(), Some("hello world"));
    }

    #[test]
    fn part4_transaction_types_roundtrip() {
        let coord_attach = Frame::amqp(
            0,
            Performative::Attach(Box::new(Attach {
                name: "txn-ctrl".into(),
                handle: 3,
                role: Role::Sender,
                snd_settle_mode: Some(SenderSettleMode::Unsettled),
                rcv_settle_mode: Some(ReceiverSettleMode::First),
                source: Some(Source::default()),
                target: None,
                coordinator: Some(Coordinator {
                    capabilities: vec!["amqp:local-transactions".into()],
                }),
                unsettled: vec![],
                incomplete_unsettled: None,
                initial_delivery_count: Some(0),
                max_message_size: None,
                offered_capabilities: vec![],
                desired_capabilities: vec![],
                properties: vec![],
            })),
        );
        let mut buf = BytesMut::new();
        coord_attach
            .encode(&mut buf, DEFAULT_MAX_FRAME_SIZE)
            .unwrap();
        let decoded = Frame::decode(&mut buf, DEFAULT_MAX_FRAME_SIZE)
            .unwrap()
            .unwrap();
        assert_eq!(decoded, coord_attach);

        let decl = Declare { global_id: None };
        assert_eq!(
            TxnCommand::from_value(&decl.to_value()).unwrap(),
            TxnCommand::Declare(decl)
        );
        let disch = Discharge {
            txn_id: Bytes::from_static(b"\x00\x01\x02\x03"),
            fail: Some(false),
        };
        assert_eq!(
            TxnCommand::from_value(&disch.to_value()).unwrap(),
            TxnCommand::Discharge(disch)
        );

        let declared = DeliveryState::Declared {
            txn_id: Bytes::from_static(b"\xaa\xbb"),
        };
        assert_eq!(
            DeliveryState::from_value(&declared.to_value()).unwrap(),
            declared
        );
        let tx_state = DeliveryState::Transactional {
            txn_id: Bytes::from_static(b"\xaa\xbb"),
            outcome: Some(Box::new(DeliveryState::Accepted)),
        };
        assert_eq!(
            DeliveryState::from_value(&tx_state.to_value()).unwrap(),
            tx_state
        );
    }

    #[test]
    fn malformed_frames_and_oom_guards_never_panic() {
        // 1. Frame size < 8
        let mut buf = BytesMut::from(&[0, 0, 0, 4, 2, 0, 0, 0][..]);
        assert!(matches!(
            Frame::decode(&mut buf, DEFAULT_MAX_FRAME_SIZE),
            Err(CodecError::InvalidFrameSize { size: 4, .. })
        ));

        // 2. Frame size > max_frame_size
        let mut buf = BytesMut::from(&[0x00, 0x10, 0x00, 0x00, 2, 0, 0, 0][..]);
        assert!(matches!(
            Frame::decode(&mut buf, 1024),
            Err(CodecError::InvalidFrameSize { .. })
        ));

        // 3. DOFF < 2
        let mut buf = BytesMut::from(&[0, 0, 0, 8, 1, 0, 0, 0][..]);
        assert!(matches!(
            Frame::decode(&mut buf, DEFAULT_MAX_FRAME_SIZE),
            Err(CodecError::InvalidDataOffset { doff: 1, .. })
        ));

        // 4. DOFF * 4 > frame_size
        let mut buf = BytesMut::from(&[0, 0, 0, 12, 4, 0, 0, 0, 0, 0, 0, 0][..]);
        assert!(matches!(
            Frame::decode(&mut buf, DEFAULT_MAX_FRAME_SIZE),
            Err(CodecError::InvalidDataOffset { doff: 4, .. })
        ));

        // 5. Invalid frame type
        let mut buf = BytesMut::from(&[0, 0, 0, 8, 2, 0x09, 0, 0][..]);
        assert_eq!(
            Frame::decode(&mut buf, DEFAULT_MAX_FRAME_SIZE),
            Err(CodecError::InvalidFrameType(0x09))
        );

        // 6. Deeply nested list exceeding MAX_DECODE_DEPTH
        let mut nested = BytesMut::new();
        for _ in 0..=MAX_DECODE_DEPTH {
            nested.put_u8(0xc0); // list8
            nested.put_u8(2); // dummy size, we'll build properly from inside out
        }
        // Build valid deeply nested list of depth MAX_DECODE_DEPTH + 2
        let mut inner = BytesMut::from(&[0x45][..]); // list0
        for _ in 0..(MAX_DECODE_DEPTH + 2) {
            let mut outer = BytesMut::new();
            outer.put_u8(0xd0); // list32
            outer.put_u32((inner.len() + 4) as u32);
            outer.put_u32(1);
            outer.put_slice(&inner);
            inner = outer;
        }
        assert_eq!(
            Value::decode(&inner),
            Err(CodecError::MaxDepthExceeded(MAX_DECODE_DEPTH))
        );

        // 7. Invalid UTF-8 in str8
        let bad_utf8 = [0xa1, 2, 0xff, 0xfe];
        assert!(matches!(
            Value::decode(&bad_utf8),
            Err(CodecError::InvalidUtf8(_))
        ));

        // 8. Declared variable length > remaining bytes (OOM / out-of-bounds guard)
        let oom_vbin32 = [0xb0, 0x7f, 0xff, 0xff, 0xff, 0x01, 0x02];
        assert!(matches!(
            Value::decode(&oom_vbin32),
            Err(CodecError::LengthOverflow { .. })
        ));

        // 9. Array32 zero-width Null OOM bomb (count = 0x0010_0000 > MAX_COLLECTION_ELEMENTS)
        let oom_array = [
            0xf0, // array32
            0x00, 0x00, 0x00, 0x05, // size = 5 (4 bytes count + 1 byte ctor)
            0x00, 0x10, 0x00, 0x00, // count = 1,048,576
            0x40, // Null constructor
        ];
        assert!(matches!(
            Value::decode(&oom_array),
            Err(CodecError::CollectionTooLarge(_))
        ));

        // 10. Odd map count
        let odd_map = [0xc1, 2, 1, 0x40];
        assert_eq!(Value::decode(&odd_map), Err(CodecError::OddMapCount(1)));

        // 11. Invalid boolean byte
        let bad_bool = [0x56, 0x02];
        assert_eq!(Value::decode(&bad_bool), Err(CodecError::InvalidBoolean(2)));
    }

    fn arb_primitive_value() -> impl Strategy<Value = Value> {
        prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Boolean),
            any::<u8>().prop_map(Value::Ubyte),
            any::<u16>().prop_map(Value::Ushort),
            any::<u32>().prop_map(Value::Uint),
            any::<u64>().prop_map(Value::Ulong),
            any::<i8>().prop_map(Value::Byte),
            any::<i16>().prop_map(Value::Short),
            any::<i32>().prop_map(Value::Int),
            any::<i64>().prop_map(Value::Long),
            any::<f32>()
                .prop_filter("finite", |f| f.is_finite())
                .prop_map(Value::Float),
            any::<f64>()
                .prop_filter("finite", |f| f.is_finite())
                .prop_map(Value::Double),
            any::<char>().prop_map(Value::Char),
            any::<i64>().prop_map(Value::Timestamp),
            any::<[u8; 16]>().prop_map(Value::Uuid),
            prop::collection::vec(any::<u8>(), 0..64).prop_map(|v| Value::Binary(Bytes::from(v))),
            ".{0,40}".prop_map(Value::String),
            "[a-zA-Z0-9:_.-]{0,32}".prop_map(Value::Symbol),
        ]
    }

    fn arb_value() -> impl Strategy<Value = Value> {
        arb_primitive_value().prop_recursive(4, 64, 6, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..6).prop_map(Value::List),
                prop::collection::vec((inner.clone(), inner.clone()), 0..5).prop_map(Value::Map),
                prop::collection::vec("[a-z0-9:-]{1,12}", 0..6)
                    .prop_map(|syms| Value::Array(syms.into_iter().map(Value::Symbol).collect())),
                prop::collection::vec(any::<u32>(), 0..6)
                    .prop_map(|nums| Value::Array(nums.into_iter().map(Value::Uint).collect())),
                (any::<u64>(), inner).prop_map(|(code, val)| {
                    Value::Described(Box::new(Descriptor::Code(code)), Box::new(val))
                }),
            ]
        })
    }

    proptest! {
        #[test]
        fn prop_value_roundtrip(val in arb_value()) {
            let mut buf = BytesMut::new();
            val.encode(&mut buf).unwrap();
            let (decoded, consumed) = Value::decode(&buf).unwrap();
            prop_assert_eq!(consumed, buf.len());
            prop_assert_eq!(decoded, val);
        }

        #[test]
        fn prop_random_bytes_never_panic_on_decode(data in prop::collection::vec(any::<u8>(), 0..256)) {
            let _ = Value::decode(&data);
            let mut buf = BytesMut::from(data.as_slice());
            let _ = Frame::decode(&mut buf, 4096);
            let _ = Message::decode(&data);
        }

        #[test]
        fn prop_transfer_frame_roundtrip(
            channel in any::<u16>(),
            handle in any::<u32>(),
            delivery_id in any::<u32>(),
            tag in prop::collection::vec(any::<u8>(), 1..16),
            settled in any::<bool>(),
            more in any::<bool>(),
            payload in prop::collection::vec(any::<u8>(), 0..512),
        ) {
            let frame = Frame::transfer(
                channel,
                Transfer {
                    handle,
                    delivery_id: Some(delivery_id),
                    delivery_tag: Some(Bytes::from(tag)),
                    message_format: Some(0),
                    settled: Some(settled),
                    more: Some(more),
                    ..Default::default()
                },
                Bytes::from(payload),
            );
            let mut buf = BytesMut::new();
            frame.encode(&mut buf, DEFAULT_MAX_FRAME_SIZE).unwrap();
            let decoded = Frame::decode(&mut buf, DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
            prop_assert_eq!(decoded, frame);
            prop_assert!(buf.is_empty());
        }
    }
}
