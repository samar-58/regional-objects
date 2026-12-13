import isNumber from "is-number";

export function label(value) {
  return isNumber(value) && Number(value) >= 0 ? "count " + value : "invalid";
}
