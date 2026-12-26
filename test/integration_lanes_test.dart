import "dart:convert";
import "dart:io";

import "package:test/test.dart";

void main() {
  // The unit run skips integration tests, so one that no lane lists never runs.
  test("every integration test belongs to a lane", () {
    final lanes = jsonDecode(
      File("tool/integration_lanes.json").readAsStringSync(),
    ) as Map<String, Object?>;
    final owned = {
      for (final lane in lanes.values)
        ...((lane! as Map<String, Object?>)["files"]! as List<Object?>)
            .cast<String>(),
    };
    final existing = {
      for (final directory in const [
        "packages/nats_core/test/browser",
        "packages/nats_core/test/integration",
        "packages/nats_jetstream/test/integration",
      ])
        for (final entity in Directory(directory).listSync(recursive: true))
          if (entity is File && entity.path.endsWith("_test.dart"))
            entity.path.replaceAll(Platform.pathSeparator, "/"),
    };

    expect(owned, existing);
  });
}
