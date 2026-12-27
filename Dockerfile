FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags=-s -o /loadpump .

FROM alpine:3.25.0
COPY --from=build /loadpump /usr/local/bin/
ENTRYPOINT ["loadpump"]
