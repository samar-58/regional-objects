import { expect, test } from "bun:test";
import { label } from "./label.js";

test("zero", () => expect(label("0")).toBe("count 0"));
test("positive", () => expect(label(12)).toBe("count 12"));
test("negative", () => expect(label(-1)).toBe("invalid"));
test("text", () => expect(label("12a")).toBe("invalid"));
