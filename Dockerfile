FROM python:3.10

WORKDIR /app

COPY . .

ENV GOOGLE_APPLICATION_CREDENTIALS="/app/key.json"

RUN pip install -r requirements.txt

CMD ["python", "car_following_service.py"]
