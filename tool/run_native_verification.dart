import "dart:io";

/// Runs what must hold on a real Linux, macOS and Windows host, outside
/// containers. Needs Dart and Go.
Future<void> main() async {
  final server = File("build/nats-server${Platform.isWindows ? ".exe" : ""}")
      .absolute
      .path;

  await _run("dart", ["pub", "get", "--enforce-lockfile"]);
  await _run("dart", ["analyze", "--fatal-infos", "--fatal-warnings"]);
  await _run("dart", ["run", "tool/run_unit_tests.dart"]);
  await _run("go", [
    "build",
    "-C",
    "tool/nats_server",
    "-o",
    server,
    "github.com/nats-io/nats-server/v2",
  ]);

  final environment = {"NATS_SERVER_BINARY": server};
  await _run("dart", [
    "run",
    "tool/run_integration_lane.dart",
    "reconnectLatest",
  ], environment);
  await _run("dart", [
    "run",
    "tool/run_native_security_verification.dart",
  ], environment);
  // Windows cannot suspend a process with a signal.
  if (!Platform.isWindows) {
    await _run("dart", [
      "run",
      "tool/run_integration_lane.dart",
      "reconnectSuspendLatest",
    ], environment);
  }
}

Future<void> _run(
  String executable,
  List<String> arguments, [
  Map<String, String>? environment,
]) async {
  stdout.writeln("Running $executable ${arguments.join(" ")}");
  final process = await Process.start(
    executable,
    arguments,
    environment: environment,
    mode: ProcessStartMode.inheritStdio,
  );
  final result = await process.exitCode;
  if (result != 0) exit(result);
}
