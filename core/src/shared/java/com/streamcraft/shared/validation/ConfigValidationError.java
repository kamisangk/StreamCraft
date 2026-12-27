package com.streamcraft.shared.validation;

/** Localizable error details shared by the operator configuration parsers. */
public interface ConfigValidationError {
    String messageKey();

    String defaultMessage();

    Object[] args();
}
