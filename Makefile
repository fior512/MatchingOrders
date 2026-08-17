BUILD_DIR = build

build:
	mkdir -p $(BUILD_DIR) && cd $(BUILD_DIR) && cmake ../ -G Ninja -DCMAKE_POLICY_VERSION_MINIMUM=3.5 && ninja -v

.PHONY: build
