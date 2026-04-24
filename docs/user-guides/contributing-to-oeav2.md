# Contributing to OEAv2 Repository for custom usecases.
This guide covers local setup, testing, and code integration for the OEAv2 repository. 

## OEA v2 Local Development Setup (Windows)

This will enable you to run the workloads locally and verify if the changes made and additions are compatible before testing it out on one of the cloud environments.

### Prerequisites

1. Install **Docker Desktop**(Needs WSL) - https://www.docker.com/products/docker-desktop
2. Install **VS Code** - https://code.visualstudio.com/
3. Install **Dev Containers** extension in VS Code

### Setup

Create the required temp directory:
```powershell
mkdir C:\spark-temp
```

### Clone the Repo and Launch

1. Open project in VS Code:


2. Press `Ctrl+Shift+P` and run:
```
Dev Containers: Rebuild and Reopen in Container
```

3. Wait 5-10 minutes for build

### Verify

Inside container terminal:
```bash
python --version
pyspark --version
ls -la /opt/oeav2/
```

### Access

- Jupyter: http://localhost:9888
- Spark UI: http://localhost:4040
- Azurite: http://localhost:11000


### Troubleshooting

View logs:
```powershell
docker logs oeav2_spark
docker logs oeav2_azurite
```

Restart:
```powershell
docker-compose down
docker-compose up -d
```

### Stop

Press `Ctrl+Shift+P` and run:
```
Close Remote Connection
```

## Code Structure

It's highly recommended to go through the 
[code-structure.md](../architecture/code-structure.md) and [class-relationships.md](../architecture/class-relationships.md) before commiting any changes/opening pull requests to ensure the the implementation/additions are aligned with the exisiting design and does not hamper the long  term maintainability of the codebase.

This ensures that:

- New implementations align with the existing architectural abstractions
- Separation of concerns is preserved
- Dependency boundaries are respected
- The long-term maintainability of the codebase is not compromised
- The pluggable, cloud-agnostic design principles remain intact


## Github Practices 

Practices which are to be followed to contribute to OEAv2

### Create Feature Branch

1. Start from development branch:
```bash
git checkout development
git pull origin development
```

2. Create your feature branch:
```bash
git checkout -b feature/your-feature-name
```

### Development Workflow

1. Make your changes and commit:
```bash
git add .
git commit -m "feat: your feature description"
```

2. Keep your branch updated with development:
```bash
git checkout development
git pull origin development
git checkout feature/your-feature-name
git merge development
```

3. Resolve any merge conflicts if they arise

4. Push your feature branch:
```bash
git push origin feature/your-feature-name
```

### Create Pull Request

1. Go to GitHub repository
2. Click "Pull requests" → "New pull request"
3. Set base branch to `development`
4. Set compare branch to `feature/your-feature-name`
5. Fill in PR template with:
   - Description of changes
   - Testing performed
   - Related issues

### PR Approval Process

Your PR will be merged after:
-  All automated tests pass
-  Code review approval from designated reviewers



