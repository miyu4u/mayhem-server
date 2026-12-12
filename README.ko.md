# Mayhem Server

[English](README.md) · [Mayhem Interconnect](https://github.com/miyu4u/mayhem-interconnect/blob/main/README.ko.md)

Mayhem Server는 세션을 등록하고 메시지를 전달하며 수신 영수증과 질문·회신 상태를 저장합니다.

어댑터는 인증된 MCP Streamable HTTP 엔드포인트 `/mcp`에 연결합니다. Cargo 워크스페이스의 `app/`은 Core, `libs/`는 공유 crate, `migrations/`는 스키마 migration을 담습니다.



## SQLite로 시작하기

Docker, Docker Compose v2 이상, Python 3, `curl`이 있는 환경에서 일반 사용자로 `packages/mayhem-server/`에서 실행합니다.



```sh
python3 scripts/init-local-compose.py
docker compose --env-file .mayhem-local/compose.env -f Compose.yaml up -d --wait
curl -fsS http://127.0.0.1:3000/ready
```

Compose는 migration과 Core에 `ghcr.io/miyu4u/mayhem-server:latest` 이미지를 사용합니다. 초기화 스크립트는 SQLite migration을 적용한 뒤 `local/default` 자격을 생성합니다. Compose는 모든 IPv4 인터페이스(기본 `0.0.0.0:3000`)에 Core의 HTTP 포트를 직접 게시합니다. 원격 클라이언트가 bearer token을 사용할 때는 네트워크 접근을 제한하고 TLS 역방향 프록시를 사용합니다. 같은 호스트에서 어댑터를 실행하려면 이 디렉터리에서 아래 설정을 내보냅니다.

```sh
export MAYHEM_MCP_URL=http://127.0.0.1:3000/mcp
export MAYHEM_BEARER_TOKEN_FILE="$PWD/.mayhem-local/local.bearer"
export MAYHEM_WORKSPACE=local MAYHEM_PROFILE=default
```

어댑터에는 `local.bearer` 경로를 전달합니다. 서버의 `config/credentials.json`과 bearer 파일은 소유자만 접근하도록 유지합니다. 게시 포트를 바꾸려면 Compose 기동 전에 `MAYHEM_PORT`를 설정하고 어댑터 URL도 맞춥니다.

추가 스택에는 별도의 `COMPOSE_PROJECT_NAME`과 절대 경로 `MAYHEM_LOCAL_DIR`를 지정하고 모든 Compose 명령에서 그 디렉터리의 `compose.env`를 사용합니다.

```sh
docker compose --env-file .mayhem-local/compose.env -f Compose.yaml logs --tail=50 core
docker compose --env-file .mayhem-local/compose.env -f Compose.yaml down --remove-orphans
```

`/health`는 프로세스 응답을, `/ready`는 Broker 요청 수락 가능 여부를 확인합니다. `down`을 실행해도 `.mayhem-local/`의 SQLite DB와 자격은 남습니다. 업데이트 전 스택을 중지하고 이 디렉터리를 백업합니다. 새 소스로 초기화를 다시 실행하면 기존 자격을 유지하면서 migration을 적용합니다.



## Core 직접 빌드 및 실행

Cargo 워크스페이스의 기준은 Rust 및 Cargo 1.99입니다. [컨테이너 빌드](ContainerFile)도 digest로 고정한 Rust 1.99 이미지를 사용합니다. `packages/mayhem-server/`에서 실행합니다.

```sh
cargo build --locked -p mayhem-core -p mayhem-migrations
```

Compose 스택을 내린 뒤 초기화한 DB와 자격 파일을 재사용해 직접 실행할 수 있습니다.

```sh
cp -n .env.example .env
cargo run --locked -p mayhem-core
```

별도 DB를 쓰려면 `DATABASE_URL`과 소유자 전용 `MAYHEM_CREDENTIALS_FILE`을 지정하고 `cargo run --locked -p mayhem-migrations -- up`을 실행한 뒤 같은 설정으로 Core를 시작합니다.

Mayhem Server는 SQLite와 PostgreSQL URL을 지원합니다. 하지만 확장 스트림·임대·RPC 기능은 SQLite 전용입니다.

원격에서 연결할 때는 TLS 역방향 프록시와 네트워크 접근 제어를 구성한 뒤 bearer token을 전달합니다.



## 검증

저장소 루트에서 `cargo test --locked --workspace`를 실행합니다. [통합 fixture](app/tests/e2e/)는 격리된 DB와 Core 프로세스를 실행합니다.

[CI](.github/workflows/ci.yml)는 PR, `main` push, `v*` 태그 push에서 실행합니다. Runner 하나에서 Clippy 검사 후 테스트 실행 파일을 한 번 컴파일합니다. 한 Step 안에서 단위·통합·E2E·PostgreSQL 17·문서 테스트를 동시에 실행하고 그룹별 결과를 표시합니다. 한 그룹이라도 실패하면 해당 Step이 실패합니다. PR에서는 변경한 Rust 파일의 포맷도 검사합니다. 수동 실행에서는 [의존성을 한 번 준비](.github/workflows/dependencies.yml)한 뒤 Rust 검사와 두 아키텍처의 이미지 빌드를 병렬로 실행합니다.

로컬에서는 schema를 생성할 수 있는 일회용 DB의 URL을 `TASK53_TEST_POSTGRES_URL`에 지정하고 저장소 루트에서 `cargo test --locked -p mayhem-core --test runtime storage_parity:: -- --ignored --test-threads=1`을 실행합니다.

### 수동 컨테이너 빌드

GitHub Actions의 [Build and publish container](.github/workflows/container.yml) → **Run workflow**에서 `main`을 선택합니다. `release_tag`를 비우면 `ghcr.io/miyu4u/mayhem-server:latest`를 게시합니다. 기존 Git 태그 `v0.1.0`을 입력하면 해당 버전의 소스를 빌드해 `ghcr.io/miyu4u/mayhem-server:v0.1.0`으로 게시합니다. 이미지 빌드는 수동 실행에서만 시작합니다. Rust 테스트와 Linux amd64·arm64 실행 검사를 모두 통과하면 두 이미지를 하나의 멀티 플랫폼 태그로 게시합니다. GHCR 게시에는 workflow 토큰의 `packages: write` 권한이 필요합니다.

Docker Compose, Python 3, curl이 있는 환경에서 일반 사용자로 저장소 루트에서 `bash scripts/smoke-container.sh`를 실행합니다. 호스트 아키텍처에 맞춰 `ContainerFile`을 빌드하고 임시 SQLite DB에 migration을 적용합니다. Core를 두 번 기동해 루프백에서 `/health`, `/ready`와 workspace 데이터 유지를 확인합니다. 첫 번째 인자로 출력 경로를 지정하면 검증한 이미지를 Docker 아카이브로 저장합니다. 종료 시 임시 스택, 이미지, 데이터를 정리합니다.

GitHub Actions는 아키텍처별로 BuildKit 레이어와 Cargo registry·컴파일 결과를 캐시합니다. 같은 소스는 레이어를 재사용하고, 소스 변경 시에는 Cargo가 기존 의존성을 재사용합니다. `ContainerFile`이 바뀌면 새 Cargo 캐시를 시작합니다. CI는 빌드한 이미지 이름을 `MAYHEM_IMAGE`에 지정해 재빌드 없이 검증하고 내보냅니다. 로컬에서도 `MAYHEM_IMAGE`에 이미 내려받은 이미지 이름을 지정하면 초기화와 실행 검사에 해당 이미지를 사용합니다.

표준 GitHub-hosted Linux runner를 사용하며 같은 PR에 새 커밋이 올라오면 이전 Rust 검사를 중단합니다. Actions에서 임시 이미지 아카이브와 Docker 빌드 기록은 하루 동안 보관합니다. GHCR에 게시한 이미지와 Actions 캐시는 별도로 관리합니다.

두 바이너리를 빌드한 뒤 현재 제품 체크아웃의 어댑터를 대상으로 발신 복구를 시험합니다.

```sh
MAYHEM_TEST_CORE="$PWD/target/debug/mayhem-core" \
MAYHEM_TEST_MIGRATION="$PWD/target/debug/mayhem-migrations" \
  python3 -B app/tests/e2e/outbound_recovery.py
```

발신 복구 fixture에는 Bun도 필요합니다. 설치된 Hermes와 OMP를 검증하려면 일치하는 바이너리와 호스트 경로를 [호스트 fixture](app/tests/e2e/verify-host-roundtrip.py)에 지정합니다(`python3 -B app/tests/e2e/verify-host-roundtrip.py --help`). 검증별 범위는 [릴리스 지원 매트릭스](https://github.com/miyu4u/mayhem-interconnect/blob/main/docs/ko/support-matrix.md)에 정리합니다.



## 라이선스

[MIT](LICENSE)
