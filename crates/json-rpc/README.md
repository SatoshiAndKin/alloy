# alloy-json-rpc

Core types for JSON-RPC 2.0 clients.

This crate includes data types and traits for JSON-RPC 2.0 requests and
responses, targeted at RPC client usage.

## Core model

A JSON-RPC call contains a method, an ID, and optional parameters; protocol
notifications omit the ID. Alloy's client-oriented `Request` always serializes
an `id`, with `Id::None` encoded as JSON `null`. Any type that implements
[`RpcSend`] may be used as parameters. Parameters are omitted when their Rust
type is zero-sized, such as `()` or `[(); 0]`; an empty `Vec` is still serialized
as `[]`.

Responses contain either a success value or an [`ErrorPayload`]. Client code
usually handles them through [`RpcResult<T, E>`], an alias for
`Result<T, RpcError<E>>`:

- `Ok(T)` means the server returned a successful result.
- `Err(RpcError::ErrorResp(_))` means the server returned a JSON-RPC error.
- `Err(RpcError::NullResp)` means a method that requires a value received JSON
  `null`.
- Other variants include serialization, deserialization, local usage,
  unsupported-feature, and transport failures.

The borrowed response aliases, such as [`BorrowedResponse`] and
[`BorrowedResponsePacket`], support inspecting payloads without first copying
them. The client-oriented [`RpcRecv`] trait requires owned response types.

Most applications should use [`alloy-rpc-client`] or [`alloy-provider`]
instead of constructing these protocol types directly.

## Optional JSON backend

Enable the `sonic-rs` Cargo feature on `alloy`, `alloy-provider`,
`alloy-rpc-client`, `alloy-pubsub`, or `alloy-json-rpc` to use Sonic for
RPC request encoding, response decoding, and raw JSON forwarding on x86-64
and AArch64. The default backend is `serde_json`. The
`alloy_json_rpc::codec` module exposes the selected backend's raw value, error,
and generic value types. Use those types with the codec functions to support
both builds. Sonic uses its lazy JSON parser to capture raw values. Alloy's
facade feature also enables Sonic for ABI files and `sol!`. Downstream projects
that enable it need the Core patches from Alloy's workspace manifest in their
root manifest.

Enable `sonic-rs-avx512` to opt into Sonic's AVX-512 implementation through the
same crates. This feature selects Sonic for RPC and works in downstream
projects that use the released Alloy Core crates.
Sonic selects its AVX-512 code when the build target enables AVX-512. For a binary you will run only on its build host, use
`-C target-cpu=native` on a compatible x86-64 CPU. AArch64 keeps its native Sonic
path.

Reqwest sends and receives bytes through the selected codec. Alloy does not
enable Reqwest's `json` feature. Other packages can enable that Cargo feature
when they share the same Reqwest version.

[`alloy-provider`]: https://docs.rs/alloy-provider/
[`alloy-rpc-client`]: https://docs.rs/alloy-rpc-client/
[`BorrowedResponse`]: https://docs.rs/alloy-json-rpc/latest/alloy_json_rpc/type.BorrowedResponse.html
[`BorrowedResponsePacket`]: https://docs.rs/alloy-json-rpc/latest/alloy_json_rpc/type.BorrowedResponsePacket.html
[`ErrorPayload`]: https://docs.rs/alloy-json-rpc/latest/alloy_json_rpc/struct.ErrorPayload.html
[`RpcRecv`]: https://docs.rs/alloy-json-rpc/latest/alloy_json_rpc/trait.RpcRecv.html
[`RpcResult<T, E>`]: https://docs.rs/alloy-json-rpc/latest/alloy_json_rpc/type.RpcResult.html
[`RpcSend`]: https://docs.rs/alloy-json-rpc/latest/alloy_json_rpc/trait.RpcSend.html
