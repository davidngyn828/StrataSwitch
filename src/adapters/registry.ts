import type { IKycProvider, IPaymentRailProvider } from './interfaces.js';

/** Runtime lookup of adapters by provider id. The router never imports a vendor directly. */
export class ProviderRegistry {
  private readonly kyc = new Map<string, IKycProvider>();
  private readonly payments = new Map<string, IPaymentRailProvider>();

  register(provider: IKycProvider | IPaymentRailProvider): this {
    const map = provider.kind === 'KYC' ? this.kyc : this.payments;
    if (this.kyc.has(provider.id) || this.payments.has(provider.id)) {
      throw new Error(`provider already registered: ${provider.id}`);
    }
    (map as Map<string, typeof provider>).set(provider.id, provider);
    return this;
  }

  /** Any provider by id, or undefined (webhook paths come from the internet: never throw on a typo). */
  get(id: string): IKycProvider | IPaymentRailProvider | undefined {
    return this.kyc.get(id) ?? this.payments.get(id);
  }

  ids(): string[] {
    return [...this.kyc.keys(), ...this.payments.keys()];
  }

  getKyc(id: string): IKycProvider {
    const p = this.kyc.get(id);
    if (!p) throw new Error(`unknown KYC provider: ${id}`);
    return p;
  }

  getPayment(id: string): IPaymentRailProvider {
    const p = this.payments.get(id);
    if (!p) throw new Error(`unknown payment provider: ${id}`);
    return p;
  }

  listKyc(): IKycProvider[] {
    return [...this.kyc.values()];
  }

  listPayment(): IPaymentRailProvider[] {
    return [...this.payments.values()];
  }
}
