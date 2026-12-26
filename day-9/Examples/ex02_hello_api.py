from fastapi import FastAPI

app = FastAPI(title="My First FastAPI Endpoint")


@app.get("/")
def hello():
    return {"message": "Hello World"}
