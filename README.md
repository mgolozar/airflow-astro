# Airflow Astro - Stock Market Data Pipeline

A comprehensive Apache Airflow project built with Astronomer for processing and analyzing stock market data. This project demonstrates modern Airflow development practices using the TaskFlow API and includes a complete testing framework.

## 🚀 Features

- **Stock Market DAG**: Automated daily stock market data processing pipeline
- **Modern Airflow**: Built with Airflow 2.7+ and TaskFlow API
- **Comprehensive Testing**: Full test suite with pytest
- **Docker Support**: Containerized development environment
- **Astronomer Integration**: Optimized for Astronomer Cloud deployment

## 📁 Project Structure

```
airflow-astro/
├── dags/                    # Airflow DAG definitions
│   └── stock_market.py     # Main stock market processing DAG
├── tests/                   # Test suite
│   ├── conftest.py         # Pytest configuration
│   └── dags/               # DAG-specific tests
├── include/                 # Additional project files
├── spark/                   # Apache Spark integration
├── requirements.txt         # Production dependencies
├── requirements-dev.txt     # Development dependencies
├── pytest.ini             # Pytest configuration
└── docker-compose.override.yml  # Local development setup
```

## 🛠️ Prerequisites

- Python 3.8+
- Docker and Docker Compose
- Astronomer CLI (optional, for deployment)

## 🚀 Quick Start

### Local Development

1. **Clone the repository**
   ```bash
   git clone <your-repo-url>
   cd airflow-astro
   ```

2. **Install development dependencies**
   ```bash
   pip install -r requirements-dev.txt
   ```

3. **Start Airflow locally**
   ```bash
   # Using Docker Compose
   docker-compose -f docker-compose.override.yml up -d
   
   # Or using Astronomer CLI
   astro dev start
   ```

4. **Access Airflow UI**
   - Open http://localhost:8080
   - Default credentials: `admin` / `admin`

### Using Astronomer CLI

1. **Install Astronomer CLI**
   ```bash
   curl -sSL install.astronomer.io | sudo bash -s
   ```

2. **Start development environment**
   ```bash
   astro dev start
   ```

3. **Deploy to Astronomer Cloud**
   ```bash
   astro deploy
   ```

## 🧪 Testing

### Run Tests

```bash
# Run all tests
pytest

# Run specific test file
pytest tests/dags/test_stock_market.py

# Run with coverage
pytest --cov=dags

# Run specific test class
pytest tests/dags/test_stock_market.py::TestStockMarketDAG
```

### Test Structure

- **Unit Tests**: Test individual DAG components
- **Integration Tests**: Test DAG loading and configuration
- **Syntax Tests**: Validate Python syntax and imports

## 📊 DAGs

### Stock Market DAG (`stock_market`)

- **Schedule**: Daily (`@daily`)
- **Start Date**: July 1, 2025
- **Purpose**: Stock market data processing pipeline
- **Tasks**: 
  - `start_processing`: Initial placeholder task

## 🔧 Configuration

### Environment Variables

- `AIRFLOW_HOME`: Project root directory
- `AIRFLOW__CORE__DAGS_FOLDER`: DAGs directory path
- `AIRFLOW__CORE__EXECUTOR`: LocalExecutor for development

### Airflow Settings

Local Airflow configuration is stored in `airflow_settings.yaml` (not committed to git).

## 🚀 Deployment

### Local Development
```bash
astro dev start
```

### Astronomer Cloud
```bash
astro deploy
```

### Production
```bash
# Build and push Docker image
docker build -t your-registry/airflow-astro:latest .
docker push your-registry/airflow-astro:latest
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

### Development Guidelines

- Follow PEP 8 style guidelines
- Add tests for new features
- Update documentation as needed
- Use conventional commit messages

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🆘 Support

- **Issues**: [GitHub Issues](https://github.com/your-username/airflow-astro/issues)
- **Documentation**: [Airflow Docs](https://airflow.apache.org/docs/)
- **Astronomer**: [Astronomer Docs](https://www.astronomer.io/docs/)

## 🙏 Acknowledgments

- Apache Airflow community
- Astronomer team for the excellent CLI and platform
- Contributors and maintainers

---

**Built with ❤️ using Apache Airflow and Astronomer**
