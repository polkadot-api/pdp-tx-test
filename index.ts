import { sr25519 } from "@polkadot-labs/hdkd-helpers";
import { Binary, createClient, type HexString } from "polkadot-api";
import { getPolkadotSigner } from "polkadot-api/signer";
import { getWsProvider, WsEvent } from "polkadot-api/ws-provider";
import { withLogs } from "./with-logs";
import { withPolkadotSdkCompat } from "polkadot-api/polkadot-sdk-compat";
import { MultiAddress, wah } from "@polkadot-api/descriptors";
import { createWriteStream } from "fs";
import { catchError, EMPTY, repeat, takeWhile } from "rxjs";

const privKey = process.env.priv_key as HexString;
const pubKey = sr25519.getPublicKey(privKey);

const signer = getPolkadotSigner(pubKey, "Sr25519", (input) =>
  sr25519.sign(input, privKey),
);

const wsEvents = {
  [WsEvent.CLOSE]: "CLOSE",
  [WsEvent.ERROR]: "ERROR",
  [WsEvent.CONNECTED]: "CONNECTED",
  [WsEvent.CONNECTING]: "CONNECTING",
};
const client = createClient(
  withLogs(
    "outter_logs.txt",
    withPolkadotSdkCompat(
      getWsProvider("wss://westend-asset-hub-rpc.polkadot.io", {
        onStatusChanged: ({ type, ...rest }) => {
          console.log(`${new Date().toISOString()} ${wsEvents[type]}`);
          console.log(rest);
        },
        innerEnhancer: (x) => withLogs(`inner_logs.txt`, x),
      }),
    ),
  ),
);

const ahApi = client.getTypedApi(wah);
const tx = ahApi.tx.Proxy.proxy({
  call: ahApi.tx.System.remark_with_event({
    remark: Binary.fromText("PDP test"),
  }).decodedCall,
  real: MultiAddress.Id("5ELXt7N4gPpN4d1E5c4wKyYhZFCaSDiH5zUxuWsgY4SNrPW5"),
  force_proxy_type: undefined,
});

let nSuccess = 0;
let nErrors = 0;

const outputFile = createWriteStream("./output.txt", { flags: "a" });
tx.signSubmitAndWatch(signer)
  .pipe(
    takeWhile((e) => {
      const now = new Date().toISOString();
      if (e.type === "signed")
        outputFile.write(`\n${now} ${e.txHash} signed\n`);

      if (e.type === "broadcasted")
        outputFile.write(`${now} ${e.txHash} broadcasted\n`);

      if (
        (e.type === "txBestBlocksState" && e.found) ||
        e.type === "finalized"
      ) {
        outputFile.write(
          `${now} ${e.txHash} success on ${e.block.hash}-${e.block.number} nSucess: ${nSuccess++} nErrors: ${nErrors}\n`,
        );
        return false;
      }
      return true;
    }),
    catchError((e) => {
      const now = new Date().toISOString();
      console.log(now);
      console.error(e);
      nErrors++;
      outputFile.write(`${now} ERROR\n`);
      return EMPTY;
    }),
    repeat(),
  )
  .subscribe();
