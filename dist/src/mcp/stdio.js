export class StdioTransport {
    input;
    output;
    onRequest;
    onNotification;
    onClose;
    buf = "";
    constructor(input, output, onRequest, onNotification, onClose) {
        this.input = input;
        this.output = output;
        this.onRequest = onRequest;
        this.onNotification = onNotification;
        this.onClose = onClose;
    }
    start() {
        this.input.setEncoding("utf8");
        this.input.on("data", (chunk) => {
            this.buf += chunk;
            let nl;
            while ((nl = this.buf.indexOf("\n")) !== -1) {
                const line = this.buf.slice(0, nl).trim();
                this.buf = this.buf.slice(nl + 1);
                if (line !== "")
                    void this.dispatch(line);
            }
        });
        this.input.on("end", this.onClose);
        this.input.on("close", this.onClose);
    }
    /** Server → client notification (e.g. notifications/claude/channel). */
    notify(method, params) {
        this.write({ jsonrpc: "2.0", method, params });
    }
    write(message) {
        this.output.write(JSON.stringify(message) + "\n");
    }
    async dispatch(line) {
        let msg;
        try {
            msg = JSON.parse(line);
        }
        catch {
            this.write({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "parse error" } });
            return;
        }
        if (typeof msg.method !== "string")
            return; // a response to us — we send no requests
        const params = msg.params ?? {};
        if (msg.id === undefined) {
            this.onNotification(msg.method, params);
            return;
        }
        try {
            const result = await this.onRequest(msg.method, params);
            this.write({ jsonrpc: "2.0", id: msg.id, result });
        }
        catch (err) {
            const code = err instanceof RpcError ? err.code : -32603;
            this.write({ jsonrpc: "2.0", id: msg.id, error: { code, message: err instanceof Error ? err.message : String(err) } });
        }
    }
}
export class RpcError extends Error {
    code;
    constructor(code, message) {
        super(message);
        this.code = code;
    }
}
