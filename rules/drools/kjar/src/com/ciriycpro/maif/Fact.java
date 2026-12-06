package com.ciriycpro.maif;

/** Факт МАИФ для правил допуска уставки (KIE Server, JSON-маршалинг Jackson). */
public class Fact implements java.io.Serializable {
    private double pressure_bar;
    private boolean allow;
    private java.util.List<String> reasons = new java.util.ArrayList<>();
    public Fact() {}
    public double getPressure_bar() { return pressure_bar; }
    public void setPressure_bar(double v) { this.pressure_bar = v; }
    public boolean isAllow() { return allow; }
    public void setAllow(boolean v) { this.allow = v; }
    public java.util.List<String> getReasons() { return reasons; }
    public void setReasons(java.util.List<String> v) { this.reasons = v; }
}
