// The checks of nats.dart: every lane runs in containers, against real servers.
package nats_dart

import (
	"context"
	"fmt"

	"dagger.io/dagger/core"
)

// The versions everything is verified against. README.md lists what to change
// together with them.
const (
	dartImage             = "dart:3.14.5@sha256:a91df4fd82323e208b097a3546cc7c9187cd6f3256cb30ce579c1dc734da6f92"
	flutterImage          = "ghcr.io/gmeligio/flutter-linux:3.50.4@sha256:13bd34817ed50832175d4ee420ffdba615df60c02894194f50724a64fe24cf31"
	browserImage          = "selenium/standalone-chromium:4.55.0-20261212@sha256:d0e779c70b1a656007100111274aebef9e40075a24bb6c138de2025de092e1b3"
	goImage               = "golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa"
	latestNatsImage       = "nats:2.15.4-alpine@sha256:fa092d225d8f01cf6a2e8dd0cb51f2dc9457a4cabc47996c18eb1c0bd79aa523"
	compatibility214Image = "nats:2.14.11-alpine@sha256:072b45f71237871f0e79137aadfcf3bec7b43dec8419f8aa3318f54f9b78c055"
	compatibility212Image = "nats:2.12.15-alpine@sha256:b270f5e2428354c0335612694d7dd2fb588148e567a5757fdff325ef9c9332e6"
	compatibility210Image = "nats:2.10.29-alpine@sha256:b83efabe3e7def1e0a4a31ec6e078999bb17c80363f881df35edc70fcb6bb927"
)

const jetStreamConfig = `
port: 4222
http_port: 8222
max_payload: 16777216
jetstream { store_dir: "/data" }
`

// The TLS options shared by every server that presents a certificate.
const serverCertificate = `
  cert_file: "/fixtures/server.pem"
  key_file: "/fixtures/server.key"
`

const externalDartConsumerPubspec = `name: nats_external_consumer
publish_to: none

environment:
  sdk: ">=3.14.0 <4.0.0"

dependencies:
  nats_core:
    git:
      url: file:///repo
      ref: main
      path: packages/nats_core
  nats_jetstream:
    git:
      url: file:///repo
      ref: main
      path: packages/nats_jetstream

dependency_overrides:
  nats_core:
    git:
      url: file:///repo
      ref: main
      path: packages/nats_core
`

const externalFlutterConsumerPubspec = `name: nats_external_flutter_consumer
publish_to: none

environment:
  sdk: ">=3.14.0 <4.0.0"

dependencies:
  flutter:
    sdk: flutter
  nats_core:
    git:
      url: file:///repo
      ref: main
      path: packages/nats_core
  nats_jetstream:
    git:
      url: file:///repo
      ref: main
      path: packages/nats_jetstream

dependency_overrides:
  nats_core:
    git:
      url: file:///repo
      ref: main
      path: packages/nats_core

dev_dependencies:
  flutter_test:
    sdk: flutter
`

type NatsDart struct {
	// +private
	Source *core.Directory
}

func New(workspace *core.Workspace) *NatsDart {
	return &NatsDart{Source: workspace.Directory("/", core.WorkspaceDirectoryOpts{
		Exclude:   []string{".dagger", ".git", ".github", "build", "coverage", "*.md"},
		Gitignore: true,
	})}
}

// Format checks the formatting of every Dart file.
//
// +check
func (m *NatsDart) Format(ctx context.Context) error {
	return passes(ctx, m.dart().WithExec([]string{
		"dart", "format", "--output=none", "--set-exit-if-changed", "packages", "test", "tool",
	}))
}

// Analyze runs the Dart analyzer.
//
// +check
func (m *NatsDart) Analyze(ctx context.Context) error {
	return passes(ctx, m.dart().WithExec([]string{"dart", "analyze", "--fatal-infos", "--fatal-warnings"}))
}

// ApiDocs generates the API documentation of both packages.
//
// +check
func (m *NatsDart) ApiDocs(ctx context.Context) error {
	return passes(ctx, m.dart().
		WithExec([]string{"dart", "doc", "--output", "/tmp/nats-core-doc", "packages/nats_core"}).
		WithExec([]string{"dart", "doc", "--output", "/tmp/nats-jetstream-doc", "packages/nats_jetstream"}))
}

// Unit runs every test that needs no server.
//
// +check
func (m *NatsDart) Unit(ctx context.Context) error {
	return passes(ctx, m.dart().WithExec([]string{"dart", "run", "tool/run_unit_tests.dart"}))
}

// ExternalGitConsumer resolves both packages from Git the way the README says, in a Dart program.
//
// +check
func (m *NatsDart) ExternalGitConsumer(ctx context.Context) error {
	return passes(ctx, gitFixture(
		core.NewContainer().
			From(dartImage).
			WithDirectory("/repo", m.Source).
			WithMountedCache("/root/.pub-cache", core.NewCacheVolume("dart-pub")),
	).
		WithNewFile("/consumer/pubspec.yaml", externalDartConsumerPubspec).
		WithNewFile(
			"/consumer/bin/main.dart",
			"import \"package:nats_core/nats_core.dart\";\n"+
				"import \"package:nats_jetstream/nats_jetstream.dart\";\n\n"+
				"void main() {\n"+
				"  final server = NatsServer.nats(\"127.0.0.1\");\n"+
				"  final options = JetStreamPublishOptions(messageId: \"consumer\");\n"+
				"  print(\"${server.uri} ${options.messageId}\");\n"+
				"}\n",
		).
		WithWorkdir("/consumer").
		WithExec([]string{"dart", "pub", "get"}).
		WithExec([]string{"dart", "analyze", "--fatal-infos", "--fatal-warnings"}).
		WithExec([]string{"dart", "run", "bin/main.dart"}))
}

// ExternalFlutterGitConsumer resolves both packages from Git the way the README says, in Flutter.
//
// +check
func (m *NatsDart) ExternalFlutterGitConsumer(ctx context.Context) error {
	const owner = "flutter:flutter"
	return passes(ctx, gitFixture(flutter().
		WithDirectory("/repo", m.Source, core.ContainerWithDirectoryOpts{Owner: owner})).
		WithDirectory("/consumer", core.NewDirectory(), core.ContainerWithDirectoryOpts{Owner: owner}).
		WithNewFile(
			"/consumer/pubspec.yaml",
			externalFlutterConsumerPubspec,
			core.ContainerWithNewFileOpts{Owner: owner},
		).
		WithNewFile(
			"/consumer/test/packages_test.dart",
			"import \"package:flutter_test/flutter_test.dart\";\n"+
				"import \"package:nats_core/nats_core.dart\";\n"+
				"import \"package:nats_jetstream/nats_jetstream.dart\";\n\n"+
				"void main() {\n"+
				"  test(\"both packages resolve from one revision\", () {\n"+
				"    expect(NatsServer.nats(\"127.0.0.1\").uri.host, \"127.0.0.1\");\n"+
				"    expect(JetStreamPublishOptions().messageId, isNull);\n"+
				"  });\n"+
				"}\n",
			core.ContainerWithNewFileOpts{Owner: owner},
		).
		WithWorkdir("/consumer").
		WithExec([]string{"flutter", "pub", "get"}).
		WithExec([]string{"flutter", "test", "--no-pub"}))
}

// FlutterConsumer compiles and tests both packages in a Flutter project.
//
// +check
func (m *NatsDart) FlutterConsumer(ctx context.Context) error {
	return passes(ctx, m.flutterConsumer().
		WithExec([]string{"flutter", "pub", "get", "--enforce-lockfile"}).
		WithExec([]string{"flutter", "test", "--no-pub"}))
}

// FlutterConsumerLock upgrades the lockfile of the Flutter consumer.
func (m *NatsDart) FlutterConsumerLock() *core.File {
	return m.flutterConsumer().
		WithExec([]string{"flutter", "pub", "upgrade"}).
		File("/consumer/pubspec.lock")
}

// FlutterBrowserConsumer runs the Flutter consumer, with its NKey signing, in Chrome.
//
// +check
func (m *NatsDart) FlutterBrowserConsumer(ctx context.Context) error {
	image := core.NewContainer(core.ContainerOpts{Platform: "linux/amd64"}).From(flutterImage)
	return passes(ctx, chrome(core.NewContainer(core.ContainerOpts{Platform: "linux/amd64"}).From(browserImage)).
		WithoutEnvVariable("DISPLAY").
		WithDirectory(
			"/opt/flutter",
			image.Directory("/home/flutter/sdks/flutter"),
			core.ContainerWithDirectoryOpts{Owner: "root:root"},
		).
		WithFile("/usr/bin/git", image.File("/usr/bin/git")).
		WithDirectory("/usr/lib/git-core", image.Directory("/usr/lib/git-core")).
		WithDirectory("/usr/share/git-core", image.Directory("/usr/share/git-core")).
		WithEnvVariable("FLUTTER_ROOT", "/opt/flutter").
		WithEnvVariable(
			"PATH",
			"/opt/flutter/bin:/opt/flutter/bin/cache/dart-sdk/bin:$PATH",
			core.ContainerWithEnvVariableOpts{Expand: true},
		).
		WithEnvVariable("HOME", "/root").
		WithDirectory("/consumer", m.flutterConsumerDirectory()).
		WithMountedCache("/root/.pub-cache", core.NewCacheVolume("flutter-browser-pub")).
		WithWorkdir("/consumer").
		WithExec([]string{"flutter", "pub", "get", "--enforce-lockfile"}).
		WithExec([]string{
			"flutter", "test", "--platform", "chrome", "--no-pub", "test/public_packages_test.dart",
		}))
}

// Compatibility214 runs the baseline against NATS Server 2.14.
//
// +check
func (m *NatsDart) Compatibility214(ctx context.Context) error {
	return passes(ctx, m.compatibility(compatibility214Image, "4", "compatibility214"))
}

// Compatibility212 runs the baseline against NATS Server 2.12.
//
// +check
func (m *NatsDart) Compatibility212(ctx context.Context) error {
	return passes(ctx, m.compatibility(compatibility212Image, "3", "compatibility212"))
}

// Compatibility210 runs the baseline against NATS Server 2.10.
//
// +check
func (m *NatsDart) Compatibility210(ctx context.Context) error {
	return passes(ctx, m.compatibility(compatibility210Image, "0", "compatibility210"))
}

// CoreLatest runs the Core tests.
//
// +check
func (m *NatsDart) CoreLatest(ctx context.Context) error {
	return passes(ctx, lane(m.withNats(m.dart(), latestNatsImage), "coreLatest"))
}

// JetStreamLatest runs the JetStream, KV and Object Store tests.
//
// +check
func (m *NatsDart) JetStreamLatest(ctx context.Context) error {
	return passes(ctx, lane(
		m.withNats(m.dart(), latestNatsImage).
			WithServiceBinding("nats-domain", m.natsServer(latestNatsImage, `
port: 4222
http_port: 8222
max_payload: 16777216
jetstream { domain: "DART", store_dir: "/data" }
`)).
			WithEnvVariable("NATS_EXPECTED_API_LEVEL", "5").
			WithEnvVariable("NATS_DOMAIN_URL", "nats://nats-domain:4222").
			WithEnvVariable("NATS_DOMAIN_API_PREFIX", "$JS.DART.API"),
		"jetStreamLatest",
	))
}

// AckSubjectV2Latest runs the tests of the second acknowledgement subject format.
//
// +check
func (m *NatsDart) AckSubjectV2Latest(ctx context.Context) error {
	return passes(ctx, lane(
		m.dart().
			WithServiceBinding("nats", m.natsServer(latestNatsImage, `
port: 4222
http_port: 8222
jetstream { domain: "ACKV2", store_dir: "/data" }
feature_flags { js_ack_fc_v2: true }
`)).
			WithEnvVariable("NATS_URL", "nats://nats:4222"),
		"ackSubjectV2Latest",
	))
}

// AccountTierLatest runs the tests of an account with tiered limits.
//
// +check
func (m *NatsDart) AccountTierLatest(ctx context.Context) error {
	fixture := golang().
		WithDirectory("/src", m.Source.Directory("tool/go_tier_fixture")).
		WithWorkdir("/src").
		WithExec([]string{"go", "run", ".", "/out"}).
		Directory("/out")
	return passes(ctx, lane(
		m.dart().
			WithServiceBinding("nats", m.natsServerWithConfig(latestNatsImage, fixture.File("nats.conf"))).
			WithFile("/run/nats-tier/user.jwt", fixture.File("user.jwt")).
			WithEnvVariable("NATS_URL", "nats://nats:4222").
			WithEnvVariable("NATS_TIER_USER_JWT_FILE", "/run/nats-tier/user.jwt"),
		"accountTierLatest",
	))
}

// GoInteropLatest exchanges data with the official Go client.
//
// +check
func (m *NatsDart) GoInteropLatest(ctx context.Context) error {
	return passes(ctx, lane(
		m.withNats(m.dart(), latestNatsImage).
			WithFile("/usr/local/bin/nats-go-interop", m.goBinary("tool/go_interop")).
			WithEnvVariable("NATS_GO_INTEROP_BINARY", "/usr/local/bin/nats-go-interop"),
		"goInteropLatest",
	))
}

// ReconnectLatest restarts servers under a live connection.
//
// +check
func (m *NatsDart) ReconnectLatest(ctx context.Context) error {
	return passes(ctx, lane(m.withServerBinary(m.dart()), "reconnectLatest"))
}

// ReconnectSuspendLatest suspends servers to prove heartbeat failures.
//
// +check
func (m *NatsDart) ReconnectSuspendLatest(ctx context.Context) error {
	return passes(ctx, lane(m.withServerBinary(m.dart()), "reconnectSuspendLatest"))
}

// JetStreamClusterLatest runs the failover and leadership tests on three nodes.
//
// +check
func (m *NatsDart) JetStreamClusterLatest(ctx context.Context) error {
	return passes(ctx, lane(m.withServerBinary(m.dart()), "jetStreamClusterLatest"))
}

// TlsLatest runs the TLS, TLS first and mutual TLS tests.
//
// +check
func (m *NatsDart) TlsLatest(ctx context.Context) error {
	tls := func(options string) *core.Service {
		return m.natsServer(latestNatsImage, fmt.Sprintf(`
port: 4222
http_port: 8222
tls {%s
  ca_file: "/fixtures/ca.pem"
  timeout: 5
  %s
}
`, serverCertificate, options))
	}
	return passes(ctx, lane(
		m.dart().
			WithServiceBinding("nats-tls", tls("")).
			WithServiceBinding("nats-tls-first", tls("handshake_first: true")).
			WithServiceBinding("nats-mtls", tls("verify: true")).
			WithDirectory("/fixtures", m.fixtures()).
			WithEnvVariable("NATS_TLS_URL", "tls://nats-tls:4222").
			WithEnvVariable("NATS_TLS_FIRST_URL", "tls://nats-tls-first:4222").
			WithEnvVariable("NATS_CA", "/fixtures/ca.pem").
			WithEnvVariable("NATS_MTLS_URL", "tls://nats-mtls:4222").
			WithEnvVariable("NATS_MTLS_CA", "/fixtures/ca.pem").
			WithEnvVariable("NATS_MTLS_CLIENT_CERT", "/fixtures/client.pem").
			WithEnvVariable("NATS_MTLS_CLIENT_KEY", "/fixtures/client.key").
			WithEnvVariable("NATS_MTLS_OUTSIDER_CERT", "/fixtures/outsider.pem").
			WithEnvVariable("NATS_MTLS_OUTSIDER_KEY", "/fixtures/outsider.key"),
		"tlsLatest",
	))
}

// AuthLatest runs the password, token, NKey and credentials tests.
//
// +check
func (m *NatsDart) AuthLatest(ctx context.Context) error {
	return passes(ctx, lane(
		m.dart().
			WithServiceBinding("nats-auth", m.natsServer(latestNatsImage, `
port: 4222
http_port: 8222
max_subscriptions: 2
authorization {
  users: [
    {
      user: "alice"
      password: "wonderland"
      permissions: {
        publish: {allow: ["allowed.>"]}
        subscribe: {allow: ["allowed.>"]}
      }
    },
    {nkey: "UD466L6EBCM3YY5HEGHJANNTN4LSKTSUXTH7RILHCKEQMQHTBNLHJJXT"}
  ]
}
`)).
			WithServiceBinding("nats-token-auth", m.natsServer(latestNatsImage, `
port: 4222
http_port: 8222
authorization { token: "latest-token" }
`)).
			WithServiceBinding(
				"nats-credentials",
				m.natsServerWithConfig(latestNatsImage, m.fixtures().File("auth.conf")),
			).
			WithDirectory("/fixtures", m.fixtures()).
			WithEnvVariable("NATS_AUTH_URL", "nats://nats-auth:4222").
			WithEnvVariable("NATS_TOKEN_AUTH_URL", "nats://nats-token-auth:4222").
			WithEnvVariable("NATS_CREDENTIALS_URL", "nats://nats-credentials:4222").
			WithEnvVariable("NATS_CREDENTIALS_FILE", "/fixtures/user.creds"),
		"authLatest",
	))
}

// WebSocketLatest runs the WebSocket tests on the VM and in Chromium.
//
// +check
func (m *NatsDart) WebSocketLatest(ctx context.Context) error {
	container := chrome(core.NewContainer().From(browserImage)).
		WithDirectory("/usr/lib/dart", core.NewContainer().From(dartImage).Directory("/usr/lib/dart")).
		WithEnvVariable(
			"PATH",
			"/usr/lib/dart/bin:$PATH",
			core.ContainerWithEnvVariableOpts{Expand: true},
		)
	container = m.withWorkspace(container).
		WithServiceBinding("nats-ws", m.natsServer(latestNatsImage, `
port: 4222
http_port: 8222
websocket { port: 8080, no_tls: true }
`)).
		WithServiceBinding("nats-wss", m.natsServer(latestNatsImage, fmt.Sprintf(`
port: 4222
http_port: 8222
websocket {
  port: 8443
  tls {%s}
}
`, serverCertificate))).
		WithServiceBinding("nats-browser", m.browserFixture()).
		WithDirectory("/fixtures", m.fixtures()).
		WithEnvVariable("NATS_WS_URL", "ws://nats-ws:8080/nats").
		WithEnvVariable("NATS_WSS_URL", "wss://nats-wss:8443/nats").
		WithEnvVariable("NATS_WS_CA", "/fixtures/ca.pem")
	return passes(ctx, lane(
		lane(container, "webSocketLatest").WithExec([]string{
			"dart", "compile", "js", "packages/nats_core/tool/websocket_browser_smoke.dart",
			"-o", "/tmp/websocket_browser_smoke.js",
		}),
		"webSocketBrowserLatest",
	))
}

// SoakSmoke runs the soak for 15 seconds.
//
// +check
func (m *NatsDart) SoakSmoke(ctx context.Context) error {
	return passes(ctx, m.Soak(15, 20260902))
}

// Soak runs random operations against one server, reproducible from the seed.
func (m *NatsDart) Soak(durationSeconds int, seed int) *core.Container {
	return m.withNats(m.dart(), latestNatsImage).WithExec([]string{
		"dart", "run", "tool/run_soak.dart",
		"--duration-seconds", fmt.Sprint(durationSeconds),
		"--seed", fmt.Sprint(seed),
	})
}

// passes succeeds when every command of the container does.
func passes(ctx context.Context, container *core.Container) error {
	_, err := container.Sync(ctx)
	return err
}

func (m *NatsDart) dart() *core.Container {
	return m.withWorkspace(core.NewContainer().From(dartImage))
}

func (m *NatsDart) withWorkspace(container *core.Container) *core.Container {
	return container.
		WithMountedCache("/root/.pub-cache", core.NewCacheVolume("dart-pub")).
		WithDirectory("/workspace", m.Source).
		WithWorkdir("/workspace").
		WithExec([]string{"dart", "pub", "get", "--enforce-lockfile"})
}

// lane runs the tests of one entry of tool/integration_lanes.json.
func lane(container *core.Container, name string) *core.Container {
	return container.WithExec([]string{"dart", "run", "tool/run_integration_lane.dart", name})
}

func (m *NatsDart) compatibility(image string, apiLevel string, name string) *core.Container {
	return lane(
		m.withNats(m.dart(), image).WithEnvVariable("NATS_EXPECTED_API_LEVEL", apiLevel),
		name,
	)
}

func (m *NatsDart) withNats(container *core.Container, image string) *core.Container {
	return container.
		WithServiceBinding("nats", m.natsServer(image, jetStreamConfig)).
		WithEnvVariable("NATS_URL", "nats://nats:4222").
		WithEnvVariable("NATS_MONITOR_URL", "http://nats:8222")
}

func (m *NatsDart) withServerBinary(container *core.Container) *core.Container {
	const path = "/usr/local/bin/nats-server"
	return container.
		WithFile(path, core.NewContainer().From(latestNatsImage).File(path)).
		WithEnvVariable("NATS_SERVER_BINARY", path)
}

func (m *NatsDart) natsServer(image string, config string) *core.Service {
	return m.natsServerWithConfig(
		image,
		core.NewFile("nats.conf", config),
	)
}

// natsServerWithConfig starts a server whose configuration listens on 4222 and monitors on 8222.
// Dagger runs a check that uses it once the server, and JetStream when enabled, reports healthy.
func (m *NatsDart) natsServerWithConfig(image string, config *core.File) *core.Service {
	return core.NewContainer().
		From(image).
		WithDirectory("/fixtures", m.fixtures()).
		WithFile("/etc/nats/nats.conf", config).
		WithMountedTemp("/data").
		WithExposedPort(4222).
		WithExposedPort(8222).
		WithDockerHealthcheck(
			[]string{"wget", "-q", "-O", "/dev/null", "http://127.0.0.1:8222/healthz"},
			core.ContainerWithDockerHealthcheckOpts{Interval: "1s", Timeout: "2s", Retries: 20},
		).
		AsService(core.ContainerAsServiceOpts{
			Args:          []string{"-c", "/etc/nats/nats.conf"},
			UseEntrypoint: true,
		})
}

// fixtures holds the test only certificates and credentials.
func (m *NatsDart) fixtures() *core.Directory {
	return m.Source.Directory("tool/security_fixtures")
}

func golang() *core.Container {
	return core.NewContainer().
		From(goImage).
		WithMountedCache("/go/pkg/mod", core.NewCacheVolume("go-mod")).
		WithMountedCache("/root/.cache/go-build", core.NewCacheVolume("go-build"))
}

func (m *NatsDart) goBinary(module string) *core.File {
	return golang().
		WithDirectory("/src", m.Source.Directory(module)).
		WithWorkdir("/src").
		WithExec([]string{"go", "build", "-trimpath", "-o", "/out/program", "."}).
		File("/out/program")
}

// browserFixture runs the servers the browser tests need from one container.
func (m *NatsDart) browserFixture() *core.Service {
	configs := core.NewDirectory().
		WithNewFile("a.conf", `
server_name: "browser-a"
port: 4222
http_port: 8222
websocket {
  port: 8080
  no_tls: true
  advertise: "nats-browser:8080"
}
cluster {
  name: "browser"
  port: 6222
}
`).
		WithNewFile("b.conf", `
server_name: "browser-b"
port: 4223
http_port: 8223
websocket {
  port: 8081
  no_tls: true
  advertise: "nats-browser:8081"
}
cluster {
  name: "browser"
  port: 6223
  routes: ["nats-route://127.0.0.1:6222"]
}
`).
		WithNewFile("origin.conf", `
port: 4224
http_port: 8224
websocket {
  port: 8082
  no_tls: true
}
`).
		WithNewFile("certificate.conf", `
port: 4225
websocket {
  port: 8444
  tls {
    cert_file: "/fixtures/browser-untrusted.pem"
    key_file: "/fixtures/browser-untrusted.key"
  }
}
`)

	return core.NewContainer().
		From(latestNatsImage).
		WithFile("/usr/local/bin/browser-fixture", m.goBinary("tool/go_browser_fixture")).
		WithDirectory("/etc/nats-browser", configs).
		WithDirectory("/fixtures", m.fixtures()).
		WithExposedPort(8080).
		WithExposedPort(8081).
		WithExposedPort(8082).
		WithExposedPort(8090).
		WithExposedPort(8444).
		AsService(core.ContainerAsServiceOpts{
			Args: []string{
				"/usr/local/bin/browser-fixture",
				"--server", "/usr/local/bin/nats-server",
				"--configs", "/etc/nats-browser",
			},
		})
}

// chrome lets a test start Chromium as root and trust the key of the test server certificate.
func chrome(container *core.Container) *core.Container {
	return container.
		WithUser("root").
		WithNewFile(
			"/usr/local/bin/chrome-for-test",
			"#!/bin/sh\n"+
				"exec /usr/bin/chromium --no-sandbox "+
				"--ignore-certificate-errors-spki-list="+
				"zS6EW4CN5pdq9RS9fovU5P9aQkkCGBTeILRShpaVWV4= \"$@\"\n",
			core.ContainerWithNewFileOpts{Permissions: 0o755},
		).
		WithEnvVariable("CHROME_EXECUTABLE", "/usr/local/bin/chrome-for-test")
}

func flutter() *core.Container {
	return core.NewContainer(core.ContainerOpts{Platform: "linux/amd64"}).
		From(flutterImage).
		WithMountedCache(
			"/home/flutter/.pub-cache",
			core.NewCacheVolume("flutter-pub"),
			core.ContainerWithMountedCacheOpts{Owner: "flutter:flutter"},
		)
}

func (m *NatsDart) flutterConsumer() *core.Container {
	return flutter().
		WithDirectory(
			"/consumer",
			m.flutterConsumerDirectory(),
			core.ContainerWithDirectoryOpts{Owner: "flutter:flutter"},
		).
		WithWorkdir("/consumer")
}

func (m *NatsDart) flutterConsumerDirectory() *core.Directory {
	return m.Source.Directory("tool/flutter_consumer").
		WithDirectory("packages", m.Source.Directory("packages"))
}

// gitFixture turns /repo into a Git repository a consumer can depend on.
func gitFixture(container *core.Container) *core.Container {
	return container.
		WithWorkdir("/repo").
		WithExec([]string{"git", "init", "--quiet", "--initial-branch=main"}).
		WithExec([]string{"git", "config", "user.name", "NATS fixture"}).
		WithExec([]string{"git", "config", "user.email", "fixture@nats.invalid"}).
		WithExec([]string{"git", "add", "."}).
		WithExec([]string{"git", "commit", "--quiet", "--message", "fixture"})
}
