import Redis from "ioredis";

describe("learn nodejs redis with JKT48", () => {
  /**
   * @type Redis
   */
  let redis = null;

  beforeEach(async () => {
    redis = new Redis({
      host: "localhost",
      port: 6379,
      db: 0,
    });
  });

  afterEach(async () => {
    await redis.quit();
  });

  it("should can ping", async () => {
    const pong = await redis.ping();
    expect(pong).toBe("PONG");
  });

  it("should support string", async () => {
    await redis.setex("name", 2, "Shania Gracia");
    let name = await redis.get("name");
    expect(name).toBe("Shania Gracia");

    await new Promise((resolve) => setTimeout(resolve, 3000));
    name = await redis.get("name");
    expect(name).toBeNull();
  });

  it("should support list", async () => {
    await redis.rpush("names", "Shania Gracia");
    await redis.rpush("names", "Freya Jayawardana");
    await redis.rpush("names", "Feni Fitriyanti");

    expect(await redis.llen("names")).toBe(3);

    const names = await redis.lrange("names", 0, -1);
    expect(names).toEqual([
      "Shania Gracia",
      "Freya Jayawardana",
      "Feni Fitriyanti",
    ]);

    expect(await redis.lpop("names")).toBe("Shania Gracia");
    expect(await redis.rpop("names")).toBe("Feni Fitriyanti");

    expect(await redis.llen("names")).toBe(1);

    await redis.del("names");
  });

  it("should support set", async () => {
    await redis.sadd("names", "Shania Gracia");
    await redis.sadd("names", "Shania Gracia");
    await redis.sadd("names", "Freya Jayawardana");
    await redis.sadd("names", "Freya Jayawardana");
    await redis.sadd("names", "Feni Fitriyanti");
    await redis.sadd("names", "Feni Fitriyanti");

    expect(await redis.scard("names")).toBe(3);

    const names = await redis.smembers("names");
    expect(names).toEqual([
      "Shania Gracia",
      "Freya Jayawardana",
      "Feni Fitriyanti",
    ]);

    await redis.del("names");
  });

  it("should support sorted set", async () => {
    await redis.zadd("names", 100, "Shania Gracia");
    await redis.zadd("names", 85, "Gita Sekar Andarini");
    await redis.zadd("names", 95, "Jessi");

    expect(await redis.zcard("names")).toBe(3);

    const names = await redis.zrange("names", 0, -1);
    expect(names).toEqual(["Gita Sekar Andarini", "Jessi", "Shania Gracia"]);

    expect(await redis.zpopmax("names")).toEqual(["Shania Gracia", "100"]);
    expect(await redis.zpopmax("names")).toEqual(["Jessi", "95"]);
    expect(await redis.zpopmax("names")).toEqual(["Gita Sekar Andarini", "85"]);

    await redis.del("names");
  });

  it("should support hash", async () => {
    await redis.hset("user:1", {
      id: "1",
      name: "Shania Gracia",
      email: "shania@example.com",
    });

    const user = await redis.hgetall("user:1");

    expect(user).toEqual({
      id: "1",
      name: "Shania Gracia",
      email: "shania@example.com",
    });

    await redis.del("user:1");
  });

  it("should support geo point", async () => {
    await redis.geoadd("sellers", 106.822673, -6.177616, "Toko A");
    await redis.geoadd("sellers", 106.820646, -6.175366, "Toko B");

    const distance = await redis.geodist("sellers", "Toko A", "Toko B", "KM");
    expect(distance).toBe(String(0.3361));

    const result = await redis.geosearch(
      "sellers",
      "fromlonlat",
      106.822443,
      -6.176966,
      "byradius",
      5,
      "km",
    );
    expect(result).toEqual(["Toko A", "Toko B"]);
  });

  it("should support hyper log log", async () => {
    await redis.pfadd("visitors", "shania", "freya", "feni");
    await redis.pfadd("visitors", "shania", "gita", "jessi");
    await redis.pfadd("visitors", "muthe", "gita", "jessi");

    const total = await redis.pfcount("visitors");
    expect(total).toBe(6);
  });

  it("should support pipeline", async () => {
    const pipeline = redis.pipeline();

    pipeline.setex("name", 2, "Shania Gracia");
    pipeline.setex("address", 2, "Indonesia");

    await pipeline.exec();

    expect(await redis.get("name")).toBe("Shania Gracia");
    expect(await redis.get("address")).toBe("Indonesia");
  });

  it("should support transaction", async () => {
    const transaction = redis.multi();

    transaction.setex("name", 2, "Shania Gracia");
    transaction.setex("address", 2, "Indonesia");

    await transaction.exec();

    expect(await redis.get("name")).toBe("Shania Gracia");
    expect(await redis.get("address")).toBe("Indonesia");
  });

  it("should support publish to stream", async () => {
    await redis.del("members");

    for (let i = 0; i < 10; i++) {
      await redis.xadd(
        "members",
        "*",
        "name",
        `Shania Gracia ${i}`,
        "address",
        "Indonesia",
      );
    }
  });

  it("should support create consumer and consumer group", async () => {
    await redis.xgroup("DESTROY", "members", "group-1");
    await redis.xgroup("CREATE", "members", "group-1", "0", "MKSTREAM");
    await redis.xgroup("CREATECONSUMER", "members", "group-1", "consumer-1");
    await redis.xgroup("CREATECONSUMER", "members", "group-1", "consumer-2");
  });

  it("should can consumer stream", async () => {
    const result = await redis.xreadgroup(
      "GROUP",
      "group-1",
      "consumer-1",
      "COUNT",
      2,
      "BLOCK",
      3000,
      "STREAMS",
      "members",
      ">",
    );
    expect(result).not.toBeNull();

    console.info(JSON.stringify(result, null, 2));
  });

  it("should can subscribe to pubsub", async () => {
    await redis.subscribe("channel-1");

    const publisher = new Redis({
      host: "localhost",
      port: 6379,
      db: 0,
    });

    const received = new Promise((resolve) => {
      redis.once("message", (channel, message) => {
        resolve({ channel, message });
      });
    });

    await publisher.publish("channel-1", "Hello from Pub/Sub test");
    const result = await received;

    expect(result).toEqual({
      channel: "channel-1",
      message: "Hello from Pub/Sub test",
    });

    await publisher.quit();
  });

  it("should can publish to pubsub", async () => {
    for (let i = 0; i < 10; i++) {
      await redis.publish("channel-1", `Hello World ${i}`);
    }
  });
});
