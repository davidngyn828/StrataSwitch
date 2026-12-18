export interface WebhookDelivery {
  url: string;
  body: string;
  headers: Record<string, string>;
  /** Total deliveries of the identical request, sent concurrently (vendor retry storm). */
  copies: number;
}

/** POST the same bytes `copies` times in parallel; returns each HTTP status (0 = network error). */
export async function deliverWebhook({ url, body, headers, copies }: WebhookDelivery): Promise<number[]> {
  const send = async () => {
    try {
      const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body });
      await res.arrayBuffer();
      return res.status;
    } catch {
      return 0;
    }
  };
  return Promise.all(Array.from({ length: Math.max(1, copies) }, send));
}
