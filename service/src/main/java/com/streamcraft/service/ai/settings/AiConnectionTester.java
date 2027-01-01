package com.streamcraft.service.ai.settings;

public interface AiConnectionTester {
    boolean test(AiSettings candidate);
}
