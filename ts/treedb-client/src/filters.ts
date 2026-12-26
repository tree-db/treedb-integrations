/**
 * Filter AST normalization for the TreeDB document service.
 */

import { InvalidFilterError } from "./errors.js";

export type BooleanOperator = "AND" | "OR" | "NOT";
export type LeafOperator = "==" | "!=" | ">" | ">=" | "<" | "<=" | "in" | "not in";

export interface BooleanFilterNode {
  operator: BooleanOperator;
  conditions: NormalizedFilter[];
}

export interface LeafFilterNode {
  field: string;
  operator: LeafOperator;
  value: unknown;
}

export type NormalizedFilter = BooleanFilterNode | LeafFilterNode;

export interface FilterInput {
  operator: string;
  field?: string | null;
  value?: unknown;
  conditions?: readonly FilterInput[] | null;
  [key: string]: unknown;
}

const BOOL_OPERATORS: Record<string, BooleanOperator> = {
  and: "AND",
  or: "OR",
  not: "NOT",
};

const LEAF_OPERATORS: Record<string, LeafOperator> = {
  "==": "==",
  "=": "==",
  eq: "==",
  $eq: "==",
  "!=": "!=",
  ne: "!=",
  $ne: "!=",
  ">": ">",
  gt: ">",
  $gt: ">",
  ">=": ">=",
  gte: ">=",
  $gte: ">=",
  "<": "<",
  lt: "<",
  $lt: "<",
  "<=": "<=",
  lte: "<=",
  $lte: "<=",
  in: "in",
  $in: "in",
  "not in": "not in",
  not_in: "not in",
  "not-in": "not in",
  nin: "not in",
  $nin: "not in",
};

const ALLOWED_KEYS = new Set(["operator", "field", "value", "conditions"]);

/**
 * Normalize and validate a TreeDB metadata filter AST.
 *
 * Unsupported operators and malformed nodes throw `InvalidFilterError` rather
 * than falling back to client-side scans.
 */
export function normalizeFilter(filter: FilterInput | null | undefined): NormalizedFilter | null {
  if (filter === null || filter === undefined) {
    return null;
  }
  if (typeof filter !== "object" || Array.isArray(filter)) {
    throw new InvalidFilterError("filter must be an object, null, or undefined");
  }
  return normalizeNode(filter, "filter");
}

function normalizeNode(raw: Record<string, unknown>, path: string): NormalizedFilter {
  const unknownKeys = Object.keys(raw)
    .filter((k) => !ALLOWED_KEYS.has(k))
    .sort();
  if (unknownKeys.length > 0) {
    throw new InvalidFilterError(`${path}: unsupported field(s): ${unknownKeys.join(", ")}`);
  }

  const rawOp = raw.operator;
  if (typeof rawOp !== "string" || rawOp.trim() === "") {
    throw new InvalidFilterError(`${path}: operator is required`);
  }
  const canonical = normalizeOperator(rawOp);
  if (canonical === "AND" || canonical === "OR" || canonical === "NOT") {
    return normalizeBoolean(raw, canonical, path);
  }
  return normalizeLeaf(raw, canonical, path);
}

function normalizeOperator(operator: string): BooleanOperator | LeafOperator {
  const key = operator.trim().toLowerCase().replace(/_/g, " ").replace(/\s+/g, " ");
  if (Object.hasOwn(BOOL_OPERATORS, key)) {
    return BOOL_OPERATORS[key];
  }
  if (Object.hasOwn(LEAF_OPERATORS, key)) {
    return LEAF_OPERATORS[key];
  }
  throw new InvalidFilterError(`unsupported filter operator ${JSON.stringify(operator)}`);
}

function normalizeBoolean(
  raw: Record<string, unknown>,
  operator: BooleanOperator,
  path: string,
): BooleanFilterNode {
  if (raw.field !== undefined && raw.field !== null && raw.field !== "") {
    throw new InvalidFilterError(`${path}: boolean operator '${operator}' cannot set field`);
  }
  if ("value" in raw && raw.value !== undefined && raw.value !== null) {
    throw new InvalidFilterError(`${path}: boolean operator '${operator}' cannot set value`);
  }
  const conditions = raw.conditions;
  if (!Array.isArray(conditions)) {
    throw new InvalidFilterError(`${path}: boolean operator '${operator}' requires conditions`);
  }
  if ((operator === "AND" || operator === "OR") && conditions.length === 0) {
    throw new InvalidFilterError(`${path}: operator '${operator}' requires at least one condition`);
  }
  if (operator === "NOT" && conditions.length !== 1) {
    throw new InvalidFilterError(`${path}: NOT requires exactly one condition`);
  }
  return {
    operator,
    conditions: conditions.map((cond, i) => {
      const childPath = `${path}.conditions[${i}]`;
      if (typeof cond !== "object" || cond === null || Array.isArray(cond)) {
        throw new InvalidFilterError(`${childPath}: condition must be a filter object`);
      }
      return normalizeNode(cond as Record<string, unknown>, childPath);
    }),
  };
}

function normalizeLeaf(
  raw: Record<string, unknown>,
  operator: LeafOperator,
  path: string,
): LeafFilterNode {
  if (
    "conditions" in raw &&
    raw.conditions !== undefined &&
    raw.conditions !== null &&
    !(Array.isArray(raw.conditions) && raw.conditions.length === 0)
  ) {
    throw new InvalidFilterError(`${path}: leaf operator '${operator}' cannot set conditions`);
  }
  const rawField = raw.field;
  if (typeof rawField !== "string" || rawField.trim() === "") {
    throw new InvalidFilterError(`${path}: field is required for operator '${operator}'`);
  }
  const field = rawField.trim();
  if (field === "embedding") {
    throw new InvalidFilterError(`${path}: embedding filters are unsupported; filter metadata fields instead`);
  }
  if (!("value" in raw)) {
    throw new InvalidFilterError(`${path}: value is required for operator '${operator}'`);
  }
  let value = raw.value;
  if (operator === "in" || operator === "not in") {
    if (!Array.isArray(value)) {
      throw new InvalidFilterError(`${path}: operator '${operator}' requires an array value`);
    }
    for (let i = 0; i < value.length; i++) {
      if (typeof value[i] === "number" && !Number.isFinite(value[i])) {
        throw new InvalidFilterError(
          `${path}.value[${i}]: filter operand must be a finite number`,
        );
      }
    }
    value = [...value];
  } else if (typeof value === "number" && !Number.isFinite(value)) {
    throw new InvalidFilterError(`${path}.value: filter operand must be a finite number`);
  }
  return { field, operator, value };
}

export { InvalidFilterError };
