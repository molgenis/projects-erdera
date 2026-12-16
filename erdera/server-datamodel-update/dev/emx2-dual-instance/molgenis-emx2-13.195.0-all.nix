let
  # Pin nixpkgs to a specific revision for full reproducibility.
  # Replace with any nixpkgs commit hash, e.g. from github.com/NixOS/nixpkgs
  nixpkgs = fetchTarball "https://github.com/NixOS/nixpkgs/archive/nixos-24.05.tar.gz";
  pkgs = import nixpkgs { config = {}; overlays = []; };

  emx2 = pkgs.fetchurl {
    url = "https://github.com/molgenis/molgenis-emx2/releases/download/v13.195.0/molgenis-emx2-13.195.0-all.jar";
    # SRI form of your sha256: 4bd81c58eaf3b5120d13bc736529addc8b35270bf3a366d8c80c0196705285d7
    # nix hash convert --hash-algo sha256 --to base64 4bd81c58eaf3b5120d13bc736529addc8b35270bf3a366d8c80c0196705285d7
    sha256 = "sha256-S9gcWOrztRINE7xzZSmt3Is1Jwvzo2bYyAwBlnBShdc=";
  };

  pgPort = "5432";
  webPort = "8080";
in
pkgs.mkShell {
  packages = [
    pkgs.jdk21
    pkgs.postgresql
  ];

  EMX2_JAR = "${emx2}";
  PGDATA = builtins.toString ./.pgdata_0;
  PGPORT = pgPort;

  MOLGENIS_HTTP_PORT = webPort;
  MOLGENIS_POSTGRES_URI = "jdbc:postgresql://127.0.0.1:${pgPort}/molgenis";
  MOLGENIS_POSTGRES_USER = "molgenis";
  MOLGENIS_POSTGRES_PASS = "molgenis";

  shellHook = ''
    # Initialise a throwaway postgres cluster in the project dir (first run only)
    if [ ! -s "$PGDATA/PG_VERSION" ]; then
      echo "Initialising PostgreSQL cluster in $PGDATA ..."
      initdb -U postgres --auth trust -E UTF8 --locale=C >/dev/null
    fi
    
    # Start postgres if not already running
    if ! pg_isready -q -h 127.0.0.1 -p "$PGPORT"; then
      pg_ctl -D "$PGDATA" -l "$PGDATA/postgres.log" -o "-k /tmp -p $PGPORT" start
    fi

    # Create the molgenis role and database if they don't exist
    psql -h 127.0.0.1 -U postgres -tc \
      "SELECT 1 FROM pg_roles WHERE rolname='molgenis'" | grep -q 1 || \
      psql -h 127.0.0.1 -U postgres -c \
      "CREATE ROLE molgenis LOGIN SUPERUSER PASSWORD 'molgenis'"

    psql -h 127.0.0.1 -U postgres -tc \
      "SELECT 1 FROM pg_database WHERE datname='molgenis'" | grep -q 1 || \
      psql -h 127.0.0.1 -U postgres -c \
      "CREATE DATABASE molgenis OWNER molgenis"

    # Wait for postgres to accept connections (max ~30s)
    for i in $(seq 1 30); do
      if pg_isready -q -h 127.0.0.1 -p "$PGPORT"; then break; fi
      sleep 1
    done
    
    pg_isready -q -h 127.0.0.1 -p "$PGPORT" || {
      echo "PostgreSQL failed to start; see $PGDATA/postgres.log" >&2
      tail -20 "$PGDATA/postgres.log" >&2
      exit 1
    }
    
    echo ""
    echo "PostgreSQL running on 127.0.0.1:$PGPORT (db: emx2)"
    echo "Start emx2:   java -jar \$EMX2_JAR"
    echo "Web app:         http://localhost:$MOLGENIS_HTTP_PORT"
    echo "Stop postgres:   pg_ctl -D \$PGDATA stop"
  '';
}
