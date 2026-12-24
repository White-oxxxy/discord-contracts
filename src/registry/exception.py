class SchemaPlanningError(Exception):
    pass


class InvalidReleaseError(SchemaPlanningError):
    pass


class InvalidBindingsError(SchemaPlanningError):
    pass


class SchemaCompatibilityError(Exception):
    pass


class UnexpectedCompatibilityLevelError(SchemaCompatibilityError):
    pass


class IncompatibleSchemaError(SchemaCompatibilityError):
    pass


class InvalidRegistryResponseError(SchemaCompatibilityError):
    pass


class SchemaPublicationError(Exception):
    pass


class UnknownRegistrationResultError(SchemaPublicationError):
    pass


class ReleaseVerificationError(SchemaPublicationError):
    pass
