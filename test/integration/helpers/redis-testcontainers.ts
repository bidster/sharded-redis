import { GenericContainer, Wait, getContainerRuntimeClient, type StartedTestContainer } from "testcontainers";

const REDIS_IMAGE = "redis:7.4-alpine";
const REDIS_PORT = 6379;

export interface StartedStandaloneRedis {
  readonly container: StartedTestContainer;
  readonly host: string;
  readonly port: number;
}

export async function hasContainerRuntime(): Promise<boolean> {
  try {
    await getContainerRuntimeClient();
    return true;
  } catch {
    return false;
  }
}

export async function startStandaloneRedis(): Promise<StartedStandaloneRedis> {
  const container = await new GenericContainer(REDIS_IMAGE)
    .withExposedPorts(REDIS_PORT)
    .withWaitStrategy(Wait.forListeningPorts())
    .start();

  return {
    container,
    host: container.getHost(),
    port: container.getMappedPort(REDIS_PORT)
  };
}
