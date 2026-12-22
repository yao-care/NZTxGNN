---
layout: default
title: Cetirizine Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 105
evidence_level: L5
indication_count: 3
drugbank_id: DB00341
monitor_inn: "Cetirizine"
predicted_indications: ["nasal cavity disease", "rosacea conjunctivitis", "recalcitrant atopic dermatitis"]
last_modified_at: 2026-12-23
description: "Cetirizine Hydrochloride: predicted new indication Nasal cavity disease (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Cetirizine Hydrochloride
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Cetirizine Hydrochloride: Nasal cavity disease
{: .text-alpha }

## One-Sentence Summary

Cetirizine hydrochloride is an oral antihistamine that selectively blocks peripheral H1 receptors. The TxGNN model predicts it may be relevant to **nasal cavity disease**, with a score of **0.9977**. These are class-level reviews and animal studies, and none tests cetirizine in this condition directly.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Nasal cavity disease |
| TxGNN Prediction Score | 0.9977 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Number of Authorizations | 3 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

Cetirizine is a selective peripheral H1-receptor antagonist. Histamine acting on H1 receptors causes blood vessel dilation, increased vascular permeability, activation of sensory nerves and increased mucus secretion in the nose. Blocking these receptors should relieve the congestion, itching, sneezing and runny nose that histamine drives. This is the main reason the prediction is mechanistically plausible. According to the Mechanism of Action section of the US FDA-approved prescribing information for cetirizine hydrochloride: "Cetirizine, a human metabolite of hydroxyzine, is an antihistamine; its principal effects are mediated via selective inhibition of peripheral H 1 receptors. The antihistaminic activity of cetirizine has been clearly documented in a variety of animal and human models." ([DailyMed: cetirizine hydrochloride prescribing information, BAJAJ MEDICAL, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=05324e41-ee3f-0e4b-e063-6294a90a102c), label version 2025-10-16; accessed 2026-12-22.) The mechanism above is a class-level description.

The term "nasal cavity disease" is very broad and covers conditions with different causes. Histamine-driven conditions such as allergic rhinitis fit the mechanism well. Infectious or structural conditions fit it much less well. The supplied literature points mostly to allergic and inflammatory nasal conditions. The indication should be narrowed to a specific disease, such as allergic rhinitis or rhinosinusitis, before any real evaluation. The high score is a computational output only. It does not show that cetirizine works for this condition.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [11291777](https://pubmed.ncbi.nlm.nih.gov/11291777/) | 2000 | Review | Allergy | Describes H1-receptor antagonism as the main mechanism of antihistamines in allergic disease, and discusses effects that may go beyond H1 blockade in allergic rhinitis |
| [37970776](https://pubmed.ncbi.nlm.nih.gov/37970776/) | 2023 | Review | Vestnik otorinolaringologii | Reviews treatment of inflammatory nose and sinus diseases according to their underlying pathology, aiming to reduce mucosal swelling and mucus |
| [35818943](https://pubmed.ncbi.nlm.nih.gov/35818943/) | 2022 | Review | Vestnik otorinolaringologii | Discusses modern H1 antihistamines in allergic rhinitis patients who also have frequent acute respiratory infections |
| [36116201](https://pubmed.ncbi.nlm.nih.gov/36116201/) | 2022 | Preclinical (mouse model, non-cetirizine intervention) | Phytomedicine | Studies a traditional Chinese herbal capsule in a mouse model of allergic rhinitis with olfactory dysfunction; cetirizine was not the intervention |
| [9301130](https://pubmed.ncbi.nlm.nih.gov/9301130/) | 1997 | Preclinical (animal model, different drug) | Arerugi [Allergy] | Tests betotastine in experimental allergic rhinitis in animals; cetirizine and terfenadine were comparators that dose-dependently reduced the nasal responses |

All five publications are reviews or animal studies. None is a human trial of cetirizine in a defined nasal disease.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2461625 | Histaclear | Cetirizine hydrochloride | Oral liq 1 mg per ml | Yes |
| 2739933 | NoumedCetirizine Hayfever&Allergy Relief | Cetirizine hydrochloride | Oral liq 1 mg per ml | Yes |
| 2500728 | Zista | Cetirizine hydrochloride | Tab 10 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Cetirizine hydrochloride is currently marketed in New Zealand. Products are available as a 1 mg/ml oral liquid (for example Histaclear and NoumedCetirizine Hayfever & Allergy Relief) and as a 10 mg tablet (Zista).

---

## Safety Considerations

Please refer to the package insert for safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score and a plausible H1-blockade mechanism. No cited study tests cetirizine in this disease, so the evidence level is L5. The predicted condition is also too broad to evaluate as it stands. Safety data from the package insert are still missing.

**To proceed, the following is needed:**
- Narrow "nasal cavity disease" to a specific, well-defined condition, such as allergic rhinitis or rhinosinusitis.
- Cetirizine-specific clinical trials or controlled studies in the narrowed condition.
- Package insert warnings, contraindications and interaction data from Medsafe.
- Detailed mechanism-of-action data from a drug database.

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-22 | "Detailed mechanism-of-action data from a drug database are not available for this report, so t" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: cetirizine hydrochloride prescribing information, BAJAJ MEDICAL, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=05324e41-ee3f-0e4b-e063-6294a90a102c) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

