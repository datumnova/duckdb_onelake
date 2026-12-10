#include "storage/onelake_http_util.hpp"

#include "storage/onelake_catalog.hpp"
#include "storage/onelake_schema_entry.hpp"
#include "onelake_api.hpp"
#include "onelake_logging.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include <unordered_set>
#include <cstdlib>
#include <functional>

namespace duckdb {

namespace {

void SetEnvIfUnset(const char *name, const string &value) {
	if (value.empty()) {
		return;
	}
	const char *existing = std::getenv(name);
	if (existing && existing[0] != '\0') {
		return;
	}
#ifdef _WIN32
	_putenv_s(name, value.c_str());
#else
	setenv(name, value.c_str(), 1);
#endif
}

void EnsureAzureClientCredentialEnv(const OneLakeCredentials &credentials) {
	if (credentials.provider != OneLakeCredentialProvider::ServicePrincipal) {
		return;
	}
	SetEnvIfUnset("AZURE_CLIENT_ID", credentials.client_id);
	SetEnvIfUnset("AZURE_TENANT_ID", credentials.tenant_id);
	SetEnvIfUnset("AZURE_CLIENT_SECRET", credentials.client_secret);
}

} // namespace

void EnsureHttpBearerSecret(ClientContext &context, OneLakeCatalog &catalog, const OneLakeSchemaEntry *schema_entry) {
	// Delta kernel defers to Azure default credentials; seed env vars so our service principal is used.
	EnsureAzureClientCredentialEnv(catalog.GetCredentials());
	ONELAKE_LOG_DEBUG(&context, "[delta] Ensuring HTTP bearer secret for workspace=%s",
	                  catalog.GetWorkspaceId().c_str());

	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);

	auto &credentials = catalog.GetCredentials();

	string workspace_id = catalog.GetWorkspaceId();
	duckdb::vector<string> dfs_scopes;
	std::unordered_set<string> dfs_seen;
	auto push_scope = [&](duckdb::vector<string> &target, std::unordered_set<string> &target_seen,
	                      const string &scope) {
		if (scope.empty()) {
			return;
		}
		if (!target_seen.insert(scope).second) {
			return;
		}
		target.push_back(scope);
	};
	auto add_scope = [&](const string &scope) {
		push_scope(dfs_scopes, dfs_seen, scope);
	};

	string base_https_dfs = "https://onelake.dfs.fabric.microsoft.com/" + workspace_id;
	string base_abfss = "abfss://" + workspace_id + "@onelake.dfs.fabric.microsoft.com";
	add_scope(base_https_dfs);
	add_scope(base_https_dfs + "/");
	add_scope(base_abfss);
	add_scope(base_abfss + "/");

	auto add_lakehouse_scopes = [&](const string &identifier) {
		if (identifier.empty()) {
			return;
		}
		add_scope(base_https_dfs + "/" + identifier);
		add_scope(base_https_dfs + "/" + identifier + "/");
		add_scope(base_https_dfs + "/" + identifier + ".Lakehouse");
		add_scope(base_https_dfs + "/" + identifier + ".Lakehouse/");
		add_scope(base_abfss + "/" + identifier);
		add_scope(base_abfss + "/" + identifier + "/");
		add_scope(base_abfss + "/" + identifier + ".Lakehouse");
		add_scope(base_abfss + "/" + identifier + ".Lakehouse/");
		add_scope(base_https_dfs + "/" + identifier + "/Tables");
		add_scope(base_abfss + "/" + identifier + "/Tables");
	};

	if (schema_entry && schema_entry->schema_data) {
		const auto &lakehouse_id = schema_entry->schema_data->id;
		const auto &lakehouse_name = schema_entry->schema_data->name;

		add_lakehouse_scopes(lakehouse_id);
		add_lakehouse_scopes(lakehouse_name);
	}

	add_scope(base_https_dfs + "/Tables");
	add_scope(base_abfss + "/Tables");

	auto register_secret = [&](const duckdb::vector<string> &scope_list) {
		if (scope_list.empty()) {
			return;
		}
		auto token_value = OneLakeAPI::GetAccessToken(context, credentials, OneLakeTokenAudience::OneLakeDfs);

		size_t current_hash = 0;
		for (const auto &s : scope_list) {
			// 0x9e3779b9 is the fractional part of the golden ratio, used in Boost's hash_combine
			// See: https://www.boost.org/doc/libs/1_55_0/doc/html/hash/reference.html#boost.hash_combine
			current_hash ^= std::hash<string> {}(s) + 0x9e3779b9 + (current_hash << 6) + (current_hash >> 2);
		}
		// 0x9e3779b9 is the fractional part of the golden ratio, used in Boost's hash_combine
		// See: https://www.boost.org/doc/libs/1_55_0/doc/html/hash/reference.html#boost.hash_combine
		current_hash ^= std::hash<string> {}(token_value) + 0x9e3779b9 + (current_hash << 6) + (current_hash >> 2);

		if (current_hash == catalog.GetLastSecretHash()) {
			ONELAKE_LOG_DEBUG(&context, "[delta] Skipping secret registration (unchanged)");
			return;
		}

		ONELAKE_LOG_DEBUG(&context, "[delta] Registering dfs HTTP bearer secret with %llu scope entries",
		                  static_cast<long long>(scope_list.size()));
		auto secret = make_uniq<KeyValueSecret>(scope_list, "http", "config", workspace_id);
		secret->secret_map["bearer_token"] = Value(token_value);
		secret->redact_keys = {"bearer_token"};

		const BaseSecret *base_ptr = secret.release();
		unique_ptr<const BaseSecret> entry(base_ptr);
		secret_manager.RegisterSecret(transaction, std::move(entry), OnCreateConflict::REPLACE_ON_CONFLICT,
		                              SecretPersistType::TEMPORARY, SecretManager::TEMPORARY_STORAGE_NAME);

		catalog.SetLastSecretHash(current_hash);
	};

	register_secret(dfs_scopes);
	ONELAKE_LOG_INFO(&context, "[delta] HTTP bearer secrets prepared for workspace=%s", workspace_id.c_str());
}

} // namespace duckdb
