package com.streamcraft.service.ai.service;

import java.util.Collection;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.stereotype.Service;

@Service
public class AssistantAccess {

    private final boolean enabled;
    private final UserDetailsService users;

    public AssistantAccess(@Value("${streamcraft.ai.enabled:false}") boolean enabled, UserDetailsService users) {
        this.enabled = enabled;
        this.users = users;
    }

    public boolean allowed(Authentication authentication) {
        if (!enabled || authentication == null || !authentication.isAuthenticated()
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
