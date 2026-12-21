declare const noticeIdBrand: unique symbol;
export type NoticeId = number & { readonly [noticeIdBrand]: true };

function isNoticeId(value: number): value is NoticeId {
  return Number.isSafeInteger(value) && value > 0;
}

export function noticeId(value: number) {
  if (isNoticeId(value)) return { ok: true as const, value };
  return { ok: false as const, error: "expected a positive notice ID" };
}
