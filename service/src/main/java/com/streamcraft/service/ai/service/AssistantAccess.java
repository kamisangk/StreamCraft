package com.streamcraft.service.ai.service;

import com.streamcraft.service.ai.settings.AiSettingsService;
import java.util.Collection;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.stereotype.Service;

@Service
public class AssistantAccess {

    private final AiSettingsService settings;
    private final UserDetailsService users;

    public AssistantAccess(AiSettingsService settings, UserDetailsService users) {
        this.settings = settings;
        this.users = users;
    }

    public boolean enabled() {
        return settings.current().enabled();
    }

    public boolean allowed(Authentication authentication) {
        return enabled() && administrator(authentication);
    }

    public boolean draftsEnabled() {
        var current = settings.current();
        return current.enabled() && current.draftsEnabled();
    }

    public boolean deploymentsEnabled() {
        var current = settings.current();
        return current.enabled() && current.deploymentsEnabled();
    }

    public boolean inspectionsEnabled() {
        var current = settings.current();
        return current.enabled() && current.inspectionsEnabled();
    }

    public boolean administrator(Authentication authentication) {
        if (authentication == null || !authentication.isAuthenticated()
                || !admin(authentication.getAuthorities())) {
            return false;
        }
        return currentAdmin(authentication.getName());
    }

    public boolean currentAdmin(String owner) {
        // Session authorities can outlive a role change or account disablement.
        try {
            UserDetails current = users.loadUserByUsername(owner);
            return current.isEnabled() && current.isAccountNonLocked() && current.isAccountNonExpired()
                    && current.isCredentialsNonExpired() && admin(current.getAuthorities());
        } catch (RuntimeException unavailable) {
            return false;
        }
    }

    private boolean admin(Collection<? extends GrantedAuthority> authorities) {
        return authorities.stream().anyMatch(role -> "ROLE_ADMIN".equals(role.getAuthority()))
                && authorities.stream().noneMatch(role -> "ROLE_INTERNAL".equals(role.getAuthority()));
    }
}
