class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  url "https://github.com/gratluri/evento/archive/refs/tags/v0.2.0.tar.gz"
  sha256 "591537952f6aaf5ff7a84f1ef3476c5c22d9ef68d4ea8a589ddecf9bfdaf0769"
  license "Apache-2.0"
  head "https://github.com/gratluri/evento.git", branch: "master"

  depends_on "rust" => :build

  def install
    system "cargo", "install", *std_cargo_args(path: ".")
  end

  test do
    assert_match "0.2.0", shell_output("#{bin}/evento --version")
  end
end
