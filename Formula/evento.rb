class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.4"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.4/evento-v0.4.4-aarch64-apple-darwin.tar.gz"
      sha256 "498a9917c6ee9431792895972677dcef6a610e0ba3ce4e7828052d29ca4f0f71"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.4/evento-v0.4.4-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "8a843d8d05eb5dbe226a630fb0bc7a92c8acb9d44baf4563465a55dabae8c384"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.4", shell_output("#{bin}/evento --version")
  end
end
