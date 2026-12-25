---
layout: default
title: Atropine
parent: Moderate Evidence (L3-L4)
nav_order: 52
evidence_level: L4
indication_count: 2
last_modified_at: 2026-11-24
description: "Atropine: predicted new indication Migraine disorder (evidence level L4). Approved use: Not available"
monitor_inn: "atropine"
predicted_indications: ["migraine disorder", "migraine with brainstem aura"]
---

# Atropine
{: .fs-9 }

Evidence Level: **L4** | Predicted Indications: **2** 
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

## Atropine: From an Anticholinergic Agent (Original Indication Not Recorded) to Migraine Disorder
{: .text-alpha }

## One-Sentence Summary

Atropine is a non-selective muscarinic (anticholinergic) drug, and its original approved indication is not recorded in the data compiled for this report.
The TxGNN model predicts it may be effective for **migraine disorder**,
but there are currently **0 clinical trials** and only **indirect, mostly preclinical literature** supporting this direction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not available (no approved indication text in the New Zealand licence records) |
| Predicted New Indication | Migraine disorder |
| TxGNN Prediction Score | 0.9956 |
| Evidence Level | L4 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for atropine: "Atropine competitively blocks the effects of acetylcholine, including excess acetylcholine due to organophosphorus poisoning, at muscarinic cholinergic receptors on smooth muscle, cardiac muscle, secretory gland cells, and in peripheral autonomic ganglia and the central nervous system." ([DailyMed: Atropen Auto-Injector (atropine) prescribing information, Meridian Medical Technologies LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e2d4307d-da8f-49f5-aac0-02355dd9ffb7), label version 2022-09-15; accessed 2026-11-19.) Based on known information, atropine is a non-selective muscarinic receptor antagonist, so its pharmacology rests on blocking cholinergic signalling. Whether that could be applied to migraine remains unproven.

Several publications suggest that the cholinergic system may take part in migraine pathophysiology. In rats, cholinergic modulation of meningeal mast cells has been linked to neurogenic inflammation in a nitroglycerin-induced migraine model. Stimulating the parasympathetic sphenopalatine ganglion causes plasma protein leakage in the dura mater. Central cholinergic pathways also contribute to antinociception in rodents. In chronic paroxysmal hemicrania, a related headache disorder, systemic atropine reduced attack-related sweating, tearing and nasal secretion.

Together these findings make a role for muscarinic blockade in migraine plausible, but the evidence is indirect and largely animal-based. The high TxGNN score is a computational prediction and is not clinical evidence. A second predicted indication, migraine with brainstem aura (score 0.9942, evidence level L5), has no trials or specific literature; its score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Of the retrieved publications, only some are relevant. None tests atropine as a treatment for migraine.

<!-- review:begin nz-lic-20261106-atropine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Three licences are valid (3 of 3), but no approved indication text is recorded for any of them." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-atropine-1 -->

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [36485173](https://pubmed.ncbi.nlm.nih.gov/36485173/) | 2024 | Preclinical | Eur J Neurosci | Cholinergic modulation of meningeal mast cells and neurogenic inflammation in a rat migraine model |
| [9344563](https://pubmed.ncbi.nlm.nih.gov/9344563/) | 1997 | Preclinical | Exp Neurol | Parasympathetic sphenopalatine ganglion stimulation induces plasma protein extravasation in rat dura mater |
| [8930196](https://pubmed.ncbi.nlm.nih.gov/8930196/) | 1996 | Preclinical | J Pharmacol Exp Ther | Central cholinergic system contributes to sumatriptan-induced antinociception in rodents |
| [2943405](https://pubmed.ncbi.nlm.nih.gov/2943405/) | 1986 | Clinical observation | Cephalalgia | In four patients with chronic paroxysmal hemicrania, systemic atropine markedly reduced attack-related sweating, tearing and nasal secretion |
| [17186568](https://pubmed.ncbi.nlm.nih.gov/17186568/) | 2007 | Review | J Appl Toxicol | Pharmacology of anisodamine, an atropine derivative and non-specific cholinergic antagonist |
| [10193781](https://pubmed.ncbi.nlm.nih.gov/10193781/) | 1999 | Preclinical | Br J Pharmacol | Effects of migraine-related drugs on nicotine-evoked relaxation of guinea-pig basilar artery (atropine used as a background agent) |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 200905 | Atropt | Atropine sulphate | Eye drops 1% | Yes |
| 2528754 | Martindale | Atropine sulphate | Inj 600 mcg per ml, 1 ml ampoule | Yes |
| 2693976 | Hikma | Atropine sulphate | Inj 600 mcg per ml, 1 ml ampoule | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-atropine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for atropine (listed in the United States as atropine sulfate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "After intramuscular administration, atropine is absorbed with peak concentration occurring at 30 min following injection. Effects of exercise: Exercise following intramuscular administration of atropine significantly increases the absorption of atropine due to increased perfusion in the muscle, with an increase in AUC by approximately 20% and C max by approximately 80%." |
| Distribution | "Atropine is distributed throughout the body. Atropine’s plasma protein binding is about 44% and saturable in the 2 to 20 mcg/mL concentration range." |
| Elimination | "The pharmacokinetics of atropine is nonlinear after intravenous administration of 0.5 to 4 mg. Atropine disappears from the blood following injection with a plasma half-life of about 2 to 4 hours." |
| Metabolism | "The major metabolites of atropine are noratropine, atropin-n-oxide, tropine, and tropic acid. The metabolism of atropine is inhibited by organophosphate pesticides." |

Source: [DailyMed: atropine sulfate prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8663ff94-8bea-4061-9fd5-3ab2e85e862e), label version 2026-09-04; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-atropine-1 -->

<!-- review:begin nz-lsmpc-20261225-atropine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Atropt, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> ATROPT EYE DROPS are indicated where it is necessary to dilate the pupil and paralyse accommodation.

Source: [Atropt — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/Atropteyedrop.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 200905; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-atropine-1 -->

## Safety Considerations

- **Drug Interactions**: 380 known interactions were found. Most of those listed are of Moderate severity, including:
  - Opioids: fentanyl, alfentanil, codeine, dihydrocodeine, tramadol
  - Other anticholinergic or sedating drugs: amitriptyline, chlorpheniramine, acrivastine, phenyltoloxamine, hyoscyamine, aclidinium, amantadine
  - Others: ethanol, botulinum toxin type A, galantamine, acetylcholine, acebutolol, loperamide

  Acetaminophen and hydrochlorothiazide interactions are Minor.
- **Class effects**: Anticholinergic adverse effects (tachycardia, blurred vision, raised intraocular pressure, dry mouth, cognitive effects) would be a concern for chronic or prophylactic use. Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only support for atropine in migraine is a computational prediction plus indirect, mostly preclinical literature, and no clinical trial has tested it. The anticholinergic side-effect and interaction burden is substantial for a chronic indication.

<!-- review:begin nz-lic-20261106-atropine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "All three New Zealand licences are valid, and the anticholinergic side-effect and interaction burden is substantial for a chronic indication." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-atropine-2 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe (a blocking gap for safety screening)
- Original approved indications and mechanism of action data
- Clinical evidence in migraine, starting with a pilot or exploratory study with a suitable formulation and route
- A risk-benefit assessment of anticholinergic adverse effects and the high interaction burden
- Clarification of the regulatory pathway for this indication, since the existing New Zealand licences carry no recorded approved indication text

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Three licences are valid (3 of 3), but no approved indication text is recorded for any of them" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "All three New Zealand licences are valid, and t" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Atropen Auto-Injector (atropine) prescribing information, Meridian Medical Technologies LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e2d4307d-da8f-49f5-aac0-02355dd9ffb7) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: atropine sulfate prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8663ff94-8bea-4061-9fd5-3ab2e85e862e) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Atropt added as a quotation | Added a sourced section | [Atropt — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/Atropteyedrop.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

