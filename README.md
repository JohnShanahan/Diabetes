# Diabetes prediction inference API

Serves `diabetes-mlp` version `1.0.0`.
MLflow run: `7fc82d20d0a9474caab02fd55feea1b2`.

## Run locally

```bash
pip install -r requirements-dev.txt
uvicorn app.main:app --port 8000
```

API documentation: http://127.0.0.1:8000/docs

## Run tests

```bash
pytest -q tests
```

## Build Docker image

```bash
docker build -t diabetes-mlp-api .
```

## Run Docker container

```bash
docker run --rm -p 8080:8080 diabetes-mlp-api
```

## Serving dependencies

- FastAPI
- Uvicorn
- Pydantic
- NumPy
- PyTorch

Pandas, scikit-learn and MLflow are not required at inference time.

## Limitations

My diabetes prediction model for prokect,
