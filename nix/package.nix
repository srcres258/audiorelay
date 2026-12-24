{
  lib,
  buildGoModule,
  makeWrapper,
  ffmpeg,
}:

buildGoModule {
  pname = "audiorelay";
  version = "0.1.0";

  # The flake source is the repository root; package.nix lives one level down.
  src = lib.cleanSource ../.;

  subPackages = [ "cmd/audiorelay" ];

  # uTLS provides the Chrome-shaped ClientHello used by the HLS fetch layer.
  # Keep this hash in sync with go.mod when dependency versions change.
  proxyVendor = true;
  vendorHash = "sha256-poOtwfjBgc04O27LHljhDMCUHk8fOt578Jv6K8drAHQ=";

  # The Go code does not link against libav/libopus yet, so cgo stays off.
  env.CGO_ENABLED = "0";

  nativeBuildInputs = [ makeWrapper ];

  # ffmpeg is executed at runtime, not linked. Put it on the wrapper's PATH so
  # the installed package works without a manually managed ffmpeg.
  postInstall = ''
    wrapProgram $out/bin/audiorelay \
      --prefix PATH : ${lib.makeBinPath [ ffmpeg ]}
  '';

  meta = {
    description = "Lightweight live audio relay: upstream HLS to Ogg Opus";
    homepage = "https://github.com/srcres258/audiorelay";
    license = lib.licenses.bsd3;
    mainProgram = "audiorelay";
    platforms = lib.platforms.linux;
  };
}
