# Contributing to Airflow Astro

Thank you for your interest in contributing to Airflow Astro! This document provides guidelines and information for contributors.

## 🤝 How to Contribute

### Reporting Issues

- Use the [GitHub issue tracker](https://github.com/your-username/airflow-astro/issues)
- Include a clear description of the problem
- Provide steps to reproduce the issue
- Include error messages and logs
- Specify your environment (OS, Python version, Airflow version)

### Suggesting Enhancements

- Use the [GitHub issue tracker](https://github.com/your-username/airflow-astro/issues)
- Clearly describe the enhancement
- Explain why this enhancement would be useful
- Provide examples of how it would work

### Submitting Code Changes

1. **Fork the repository**
2. **Create a feature branch**
   ```bash
   git checkout -b feature/your-feature-name
   ```
3. **Make your changes**
4. **Add tests** for new functionality
5. **Ensure all tests pass**
   ```bash
   pytest
   ```
6. **Commit your changes** using conventional commit format
   ```bash
   git commit -m "feat: add new stock data processing task"
   ```
7. **Push to your fork**
   ```bash
   git push origin feature/your-feature-name
   ```
8. **Create a Pull Request**

## 📋 Development Guidelines

### Code Style

- Follow [PEP 8](https://www.python.org/dev/peps/pep-0008/) style guidelines
- Use meaningful variable and function names
- Add docstrings to all public functions and classes
- Keep functions focused and single-purpose
- Limit line length to 88 characters (Black formatter default)

### Testing

- Write tests for all new functionality
- Ensure test coverage doesn't decrease
- Use descriptive test names
- Group related tests in test classes
- Mock external dependencies

### DAG Development

- Use descriptive DAG and task IDs
- Add proper documentation and tags
- Set appropriate retry policies
- Use TaskFlow API when possible
- Follow Airflow best practices

### Commit Messages

Use [Conventional Commits](https://www.conventionalcommits.org/) format:

```
type(scope): description

[optional body]

[optional footer]
```

Types:
- `feat`: New feature
- `fix`: Bug fix
- `docs`: Documentation changes
- `style`: Code style changes
- `refactor`: Code refactoring
- `test`: Adding or updating tests
- `chore`: Maintenance tasks

Examples:
```
feat(dags): add stock market data validation task
fix(tests): resolve import error in test_stock_market
docs(readme): update installation instructions
```

## 🛠️ Development Setup

### Prerequisites

- Python 3.8+
- Docker and Docker Compose
- Git

### Local Development

1. **Clone your fork**
   ```bash
   git clone https://github.com/your-username/airflow-astro.git
   cd airflow-astro
   ```

2. **Install development dependencies**
   ```bash
   pip install -r requirements-dev.txt
   ```

3. **Set up pre-commit hooks** (optional)
   ```bash
   pre-commit install
   ```

4. **Start Airflow locally**
   ```bash
   astro dev start
   ```

### Running Tests

```bash
# Run all tests
pytest

# Run with coverage
pytest --cov=dags --cov-report=html

# Run specific tests
pytest tests/dags/test_stock_market.py

# Run linting
flake8 dags/ tests/
black --check dags/ tests/
```

## 📚 Documentation

### Code Documentation

- Use Google-style docstrings
- Document all public APIs
- Include examples in docstrings
- Keep documentation up-to-date

### README Updates

- Update README.md when adding new features
- Include setup instructions for new components
- Update project structure diagrams
- Add examples of usage

## 🔍 Code Review Process

1. **Automated Checks**
   - All tests must pass
   - Code coverage must not decrease
   - Linting checks must pass
   - No merge conflicts

2. **Review Requirements**
   - At least one maintainer must approve
   - All review comments must be addressed
   - Code follows project guidelines

3. **Review Checklist**
   - [ ] Code follows style guidelines
   - [ ] Tests are included and pass
   - [ ] Documentation is updated
   - [ ] No breaking changes (unless documented)
   - [ ] Dependencies are appropriate

## 🚀 Release Process

### Versioning

We use [Semantic Versioning](https://semver.org/):
- `MAJOR.MINOR.PATCH`
- `MAJOR`: Breaking changes
- `MINOR`: New features, backward compatible
- `PATCH`: Bug fixes, backward compatible

### Release Steps

1. **Create release branch**
   ```bash
   git checkout -b release/v1.0.0
   ```

2. **Update version numbers**
   - Update `__version__` in relevant files
   - Update CHANGELOG.md

3. **Create release commit**
   ```bash
   git commit -m "chore: release version 1.0.0"
   ```

4. **Create GitHub release**
   - Tag the release
   - Write release notes
   - Attach release artifacts

## 🆘 Getting Help

- **GitHub Issues**: For bugs and feature requests
- **GitHub Discussions**: For questions and general discussion
- **Documentation**: Check the README and inline code docs
- **Airflow Community**: For Airflow-specific questions

## 📝 License

By contributing to this project, you agree that your contributions will be licensed under the MIT License.

## 🙏 Recognition

Contributors will be recognized in:
- README.md contributors section
- GitHub contributors page
- Release notes

Thank you for contributing to Airflow Astro! 🚀
