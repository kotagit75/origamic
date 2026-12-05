# 🤝 CONTRIBUTING - Contribution Guide for Origamic

> [!NOTE]
> Contributions are very welcome! Please feel free to open issues or submit PRs.  
> Also, simply starring ⭐️ this repository is a huge encouragement for development.

## Environment Setup
```bash
git clone https://github.com/kotagit75/origamic.git
cd origamic
```
Start the server and client in separate terminals:
```bash
cargo run -p example-server
cargo run -p example-client
```
There are other sample codes available:
- [Client](examples/example-client)
- [Server](examples/example-server)
- [HTTP Client](examples/example-http-client)
- [HTTP Server](examples/example-http-server)
- [Noise Client](examples/example-noise-client)
- [Noise Server](examples/example-noise-server)

## Development Workflow
### 1. Create an Issue
Issues are not required for minor changes.
Before opening an issue, please check existing issues to see if a similar report already exists.
Bug reports should include the following:

- Steps to reproduce
- Expected and actual behavior
- Environment information (OS, version, etc.)

### 2. Create a Branch
Branch naming conventions are as follows:
- New features: `feature/xxx`
- Bug fixes: `fix/xxx`
- Refactoring: `refactor/xxx`
- Documentation updates/additions: `docs/xxx`

If there is a related issue, please include the issue number in the branch name.  
Example: `feature/2-expand-decorator`

### 3. Create a PR
Please make sure that CI passes before creating a PR.

## What to Read Next

- [onboarding.md](docs/onboarding.md): Step-by-step instructions for newcomers
- [architecture.md](docs/concepts/architecture.md): Detailed architecture
