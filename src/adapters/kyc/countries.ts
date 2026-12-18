/** ISO 3166-1 alpha-2 → alpha-3; both KYC vendors want alpha-3. */
export const ALPHA3: Readonly<Record<string, string>> = {
  AT: 'AUT', BE: 'BEL', DE: 'DEU', ES: 'ESP', FR: 'FRA', GB: 'GBR', IE: 'IRL',
  IT: 'ITA', NL: 'NLD', PT: 'PRT', US: 'USA',
};

export function toAlpha3(country: string): string {
  const a3 = ALPHA3[country];
  if (!a3) throw new Error(`no alpha-3 mapping for ${country}`);
  return a3;
}
