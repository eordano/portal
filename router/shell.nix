{
  pkgs ? import <nixpkgs> { },
}:
pkgs.mkShell {
  packages = [
    pkgs.python313
    pkgs.uv
    pkgs.gcc
    pkgs.patchelf
    pkgs.git
  ];
  env.UV_PYTHON = "${pkgs.python313}/bin/python3.13";
  env.UV_PYTHON_DOWNLOADS = "never";
  shellHook = ''
    export TRITON_LIBCUDA_PATH=/run/opengl-driver/lib
    export LD_LIBRARY_PATH=${
      pkgs.lib.makeLibraryPath [
        pkgs.stdenv.cc.cc.lib
        pkgs.zlib
      ]
    }:/run/opengl-driver/lib
  '';
}
