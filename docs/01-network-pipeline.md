# 네트워크 파이프라인 (Network Pipeline)

## 개요 (Overview)

Mini-Kafka의 네트워크 파이프라인은 Netty를 기반으로 하며, TCP 연결에서 Kafka 프로토콜 요청을 파싱하고, 적절한 핸들러로 라우팅하고, 응답을 인코딩하여 클라이언트로 전송합니다.

Kafka 프로토콜은 모든 메시지에 4바이트 길이 접두사(Big-Endian)를 사용합니다. 요청 헤더는 API 버전에 따라 유연한(flexible) 형식을 지원합니다.

## 네트워크 파이프라인 흐름 (Network Pipeline Flow)

```mermaid
graph LR
    TCP["TCP Connection<br/>(Client)"]
    LF["LengthFieldBasedFrameDecoder<br/>(Netty)"]
    DECODER["KafkaRequestDecoder<br/>Parse Header"]
    HANDLER["KafkaRequestHandler<br/>Route Request"]
    ROUTER["RequestRouter<br/>Handler Dispatch"]
    BUSINESS["Business Handler<br/>(ApiVersions, Produce, etc.)"]
    ENC["KafkaResponseEncoder<br/>Length Prefix + Header + Body"]
    RESP["TCP Response<br/>(Client)"]

    TCP -->|Raw Bytes| LF
    LF -->|Complete Frame<br/>4B Length Stripped| DECODER
    DECODER -->|KafkaRequest<br/>Header + Body| HANDLER
    HANDLER -->|Route by API Key| ROUTER
    ROUTER -->|Handler Lookup| BUSINESS
    BUSINESS -->|KafkaResponse<br/>Correlation ID| ENC
    ENC -->|4B Length +<br/>Encoded Body| RESP
```

## 요청 프레임 형식 (Request Frame Format)

```
[4-byte length: int32]
[api_key: int16]
[api_version: int16]
[correlation_id: int32]
[client_id: string (int16 prefix)]
[header tagged fields: flexible only]
[request body: variable]
```

**프레임 크기 계산:**
- 4-byte 길이 필드는 길이 필드 자신을 제외한 나머지 바이트 수를 나타냅니다.
- Netty의 `LengthFieldBasedFrameDecoder`에서 4-byte 길이 필드를 제거하고, 페이로드만 다음 핸들러로 전달합니다. (`initialBytesToStrip=4`)

## 응답 프레임 형식 (Response Frame Format)

```
[4-byte length: int32]        ← written at the end (length of header + body)
[correlation_id: int32]
[header tagged fields: flexible only]
[response body: variable]
```

**응답 인코딩 프로세스:**
1. 4-byte 길이 필드를 위한 공간 예약
2. Response header 작성 (correlation_id, tagged fields if flexible)
3. Response body 작성 (handler에서 제공)
4. 실제 길이 계산 및 4-byte 길이 필드 역기입

## 구현 상세 (Implementation Details)

### KafkaRequestDecoder
**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/network/KafkaRequestDecoder.kt`

- `MessageToMessageDecoder<ByteBuf>`를 상속 (ByteToMessageDecoder 아님)
- 이미 완전한 프레임이 전달되므로 추가 버퍼링 불필요
- `RequestHeader.parse()`로 헤더 파싱
- 헤더 이후의 바이트는 body로 유지됨

### KafkaResponseEncoder
**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/network/KafkaResponseEncoder.kt`

- `MessageToByteEncoder<KafkaResponse>` 구현
- 4-byte 길이 필드 자리 예약 후, 인덱스 저장
- Response header 및 body 작성
- 작성된 바이트 수 계산 후, 길이 필드 역기입 (`out.setInt(lengthIndex, totalLength)`)

### KafkaRequestHandler
**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/network/KafkaRequestHandler.kt`

- `ChannelInboundHandlerAdapter` 구현
- `KafkaRequest` 객체를 `RequestRouter`로 라우팅
- `ctx.channel().writeAndFlush(response)` 사용 (tail부터 인코더로)
- 예외 발생 시 채널 닫기

### KafkaServerBootstrap
**파일:** `/Users/ksh/kafka/server/src/main/kotlin/com/minikafka/server/network/KafkaServerBootstrap.kt`

Netty 파이프라인 구성:
1. `LengthFieldBasedFrameDecoder(maxFrameLength=100MB, lengthFieldOffset=0, lengthFieldLength=4, lengthAdjustment=0, initialBytesToStrip=4)`
2. `KafkaRequestDecoder` - 헤더 파싱
3. `KafkaRequestHandler` - 라우팅
4. `KafkaResponseEncoder` - 응답 인코딩

## RequestHeader 파싱 (Request Header Parsing)
**파일:** `/Users/ksh/kafka/protocol/src/main/kotlin/com/minikafka/protocol/header/RequestHeader.kt`

```
1. apiKey (int16) 읽기
2. apiVersion (int16) 읽기
3. correlationId (int32) 읽기
4. headerVersion 유도 (apiKey + apiVersion 기반)
5. clientId 읽기 (legacy int16-prefixed string, always)
6. headerVersion >= 2인 경우, tagged fields 스킵
```

clientId는 항상 legacy string 형식을 사용합니다 (header version에 관계없이). 이는 구형 브로커가 최신 클라이언트의 요청도 파싱할 수 있도록 합니다.

## 에러 처리 (Error Handling)

- 채널 읽기 중 예외 발생 → 로깅 후 채널 종료
- 요청 처리 완료 후 body ByteBuf 해제 (reference counting)
