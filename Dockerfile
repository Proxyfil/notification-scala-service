FROM eclipse-temurin:21-jdk-jammy AS build

WORKDIR /app

RUN apt-get update \
	&& apt-get install -y --no-install-recommends curl ca-certificates bash \
	&& rm -rf /var/lib/apt/lists/*

RUN curl -fsSL https://raw.githubusercontent.com/dwijnand/sbt-extras/master/sbt \
	-o /usr/local/bin/sbt \
	&& chmod +x /usr/local/bin/sbt

# Copy build definition first to leverage Docker layer caching for dependencies.
COPY build.sbt ./
COPY project ./project
RUN sbt -batch update

# Copy sources and compile during the build stage.
COPY src ./src
RUN sbt -batch clean assembly

FROM eclipse-temurin:21-jre-jammy AS runtime

WORKDIR /app

COPY --from=build /app/target/scala-3.8.3/app.jar /app/app.jar

CMD ["java", "-jar", "/app/app.jar"]
