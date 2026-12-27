import "package:test/test.dart";

import "../tool/run_native_security_verification.dart";

void main() {
  test("NATS config paths quote and normalize Windows separators", () {
    expect(
      natsConfigPath(r"C:\fixtures\native test\server.pem"),
      r'"C:/fixtures/native test/server.pem"',
    );
  });

  test("WebSocket security material must be complete", () {
    expect(
      () => webSocketServerConfig(port: 8443, certificate: "server.pem"),
      throwsArgumentError,
    );
    expect(
      () => webSocketServerConfig(port: 8443, key: "server.key"),
      throwsArgumentError,
    );
  });
}
