import type { NoticeId } from "./brands.ts";
import type { ReadConnection } from "./generated/marmot.ts";
import type { NoticeStatus } from "./generated/value_sets.ts";
import {
  findNotice,
  findPrevious,
  firstNotice,
  listNotices,
  type FindNoticeRow,
  type FirstNoticeRow,
  type ListNoticesRow,
} from "./notices.generated.ts";

export function verifyTypes(conn: ReadConnection, id: NoticeId) {
  const row: FindNoticeRow | undefined = findNotice(conn, { id });
  const prior: NoticeStatus | null | undefined = findPrevious(conn, { id });
  const first: FirstNoticeRow | undefined = firstNotice(conn);
  const all: ListNoticesRow[] = listNotices(conn);
  const resultId: NoticeId | undefined = row?.id;
  // @ts-expect-error a lookup requires a branded notice ID
  findNotice(conn, { id: 1 });
  // @ts-expect-error no row is a possible result
  const required: FindNoticeRow = findNotice(conn, { id });
  // @ts-expect-error a nullable scalar can also be a missing row
  const nonMissing: NoticeStatus | null = findPrevious(conn, { id });
  // @ts-expect-error the existing list is the only list function in this module
  const rows: FindNoticeRow[] = findNotice(conn, { id });
  return { row, prior, first, all, resultId, required, nonMissing, rows };
}
