# tigerbeetle

A blocking client for [TigerBeetle](https://tigerbeetle.com), the financial ledger database, over its official C library `tb_client`. Linux only for now.

```blood
provide { std.sys.Host, tigerbeetle.Native } {
    let c = tigerbeetle.Client.open(0, "127.0.0.1:3001")?
    defer c.close()
    let bank = tigerbeetle.U128 { lo: 1 }
    let ana = tigerbeetle.U128 { lo: 2 }
    let _ = c.create_accounts([
        tigerbeetle.Account { id: bank, ledger: 1, code: 1 },
        tigerbeetle.Account { id: ana, ledger: 1, code: 1, flags: tigerbeetle.DEBITS_MUST_NOT_EXCEED_CREDITS },
    ])?
    let results = c.create_transfers([tigerbeetle.Transfer {
        id: tigerbeetle.U128 { lo: 100 }
        debit_account_id: bank
        credit_account_id: ana
        amount: tigerbeetle.U128 { lo: 1_000 }
        ledger: 1
        code: 1
    }])?
    assert results[0].is_applied()
}
```

- **Results:** a create call returns one `Created` per event, in order. A refused event is not a failure of the call: check `status` against constants such as `EXCEEDS_CREDITS`.
- **Timeouts:** after `Error.Timeout` the operation may still have been applied. Send it again with the same ids; `is_applied` accepts both `CREATED` and `TRANSFER_EXISTS`.
- **Concurrency:** tasks can share one `Client`. `tb_client` merges concurrent calls into one batch.
- **Batch size:** up to 8,189 events. A server started with `--development` accepts fewer and answers `Error.Batch`.
- **Logs:** `tb_client` writes its errors and warnings to stderr. While a server is down, the package shows one failed connection every 30 seconds per process and counts the ones it omits.

## Native dependency

The client and the server versions must be compatible; this package is tested with 0.18.2. Put `tb_client.h` in `/usr/local/include` and `libtb_client.a` in `/usr/local/lib`. Both ship in [`tigerbeetle-go`](https://github.com/tigerbeetle/tigerbeetle-go) v0.18.2 under `native/` (rename `libtb_client_x86_64-linux.a` or its `aarch64` twin), or build them from the TigerBeetle source.

## Tests

The tests need a running server, so they carry the `live` tag:

```sh
tigerbeetle format --cluster=0 --replica=0 --replica-count=1 /tmp/0.tigerbeetle
tigerbeetle start --addresses=127.0.0.1:3001 --cache-grid=256MiB /tmp/0.tigerbeetle
blood test pkg/tigerbeetle/
```
