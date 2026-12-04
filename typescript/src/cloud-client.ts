import * as defaults from "./defaults.js";
import {
  OidcTokenManager,
  hasAmbientOidcEnv,
  isLocalhostUrl,
} from "./oidc.js";
import {
  deleteSandboxImageWithCredentials,
  findSandboxImageByNameWithCredentials,
  listSandboxImagesWithCredentials,
  type SandboxImageCatalogCredentials,
} from "./sandbox-image.js";
import type { CloudClientOptions, SandboxTemplate } from "./cloud-models.js";

export class CloudClient {
  private readonly apiUrl: string;
  private readonly explicitApiKey?: string;
  private readonly organizationId?: string;
  private readonly projectId?: string;
  private readonly oidcToken?: string;
  private readonly oidcPolicyId?: string;
  private readonly oidcAudience?: string;
  private readonly oidcManagers = new Map<string, OidcTokenManager>();

  constructor(options?: CloudClientOptions) {
    this.apiUrl = options?.apiUrl ?? defaults.API_URL;
    this.explicitApiKey = options?.apiKey?.trim() || undefined;
    this.organizationId = options?.organizationId;
    this.projectId = options?.projectId;
    this.oidcToken = options?.oidcToken?.trim() || undefined;
    this.oidcPolicyId = options?.oidcPolicyId?.trim() || undefined;
    this.oidcAudience = options?.oidcAudience?.trim() || undefined;
  }

  static forCloud(options?: CloudClientOptions): CloudClient {
    return new CloudClient(options);
  }

  /** No-op; the client holds no connections. */
  close(): void {}

  /**
   * Delete a registered CAS or legacy sandbox image by name or id through the
   * merged catalog, with this client's credentials: an `image_` id or a name
   * the CAS image registry knows deletes a CAS image, a `sandbox_template_` id
   * or a name registered only in the legacy image registry deletes a legacy
   * image.
   * A name is deleted from both the CAS and the legacy image registries.
   * Rejects when neither catalog knows the reference. The same semantics
   * and accepted differences as the module-level `deleteSandboxImage`.
   */
  async deleteSandboxImage(imageName: string): Promise<void> {
    await deleteSandboxImageWithCredentials(
      await this.catalogCredentials(),
      imageName,
    );
  }

  /**
   * Look up a registered CAS or legacy sandbox image by name or id through
   * the merged catalog, with this client's credentials. Returns the image in
   * the sandbox-template shape, or `null` when neither the CAS nor the legacy
   * image registry knows the reference. An explicit organization/project
   * scope (the client's, or the call's override) addresses that project's
   * routes directly, as before; without one the key's own scope applies.
   */
  async findSandboxImageByName(
    imageName: string,
    options?: { organizationId?: string; projectId?: string },
  ): Promise<SandboxTemplate | null> {
    return findSandboxImageByNameWithCredentials(
      await this.catalogCredentials(options),
      imageName,
    );
  }

  /**
   * List every registered sandbox image of the project (CAS and legacy, in
   * the sandbox-template shape, newest first) through the merged catalog,
   * with this client's credentials. An explicit organization/project scope
   * (the client's, or the call's override) addresses that project's routes
   * directly, as before; without one the key's own scope applies.
   */
  async listSandboxImages(
    options?: { organizationId?: string; projectId?: string },
  ): Promise<SandboxTemplate[]> {
    return listSandboxImagesWithCredentials(
      await this.catalogCredentials(options),
    );
  }

  private async catalogCredentials(
    options?: { organizationId?: string; projectId?: string },
  ): Promise<SandboxImageCatalogCredentials> {
    const projectId = options?.projectId ?? this.projectId;
    const explicitKey =
      this.explicitApiKey ??
      (process.env.TENSORLAKE_API_KEY?.trim() || undefined);
    let resolvedApiKey = explicitKey;

    if (!resolvedApiKey) {
      const explicitOidc = Boolean(this.oidcToken || this.oidcPolicyId);
      const ambientOidc =
        !isLocalhostUrl(this.apiUrl) && hasAmbientOidcEnv(projectId);
      if (explicitOidc || ambientOidc) {
        const cacheKey = `${projectId ?? ""}|${this.oidcPolicyId ?? ""}`;
        let manager = this.oidcManagers.get(cacheKey);
        if (!manager) {
          manager = new OidcTokenManager({
            apiUrl: this.apiUrl,
            projectId,
            policyId: this.oidcPolicyId,
            audience: this.oidcAudience,
            tokenProvider: this.oidcToken
              ? () => this.oidcToken!
              : undefined,
          });
          this.oidcManagers.set(cacheKey, manager);
        }
        resolvedApiKey = await manager.getToken();
      }
    }

    return {
      apiUrl: this.apiUrl,
      apiKey: resolvedApiKey,
      organizationId: options?.organizationId ?? this.organizationId,
      projectId,
    };
  }
}
